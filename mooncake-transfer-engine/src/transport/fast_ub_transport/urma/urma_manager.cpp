/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Description: Urma manager for urma context, jfce, jfs, jfr, jfc queues, etc.
 */
#include "urma/urma_manager.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstdint>
#include <cstring>
#include <limits>
#include <ostream>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <sys/mman.h>
#include <sys/types.h>
#include <unistd.h>

#include <urma_opcode.h>

#include "urma/urma_dlopen_util.h"
#include "urma/urma_port_status_provider.h"

namespace mooncake::fast_ub_transport {
constexpr int FAILURE_LOG_RATE = 100;
namespace {
constexpr uint32_t K_URMA_WARNING_LOG_EVERY_N = 100;
constexpr uint32_t K_URMA_ERROR_LOG_EVERY_N = 100;
constexpr uint32_t K_URMA_POOL_EXHAUSTED_LOG_EVERY_N = 5000;
constexpr uint32_t URMA_LOG_LIMIT_MS = 1;
constexpr uint32_t URMA_WRITE_VLOG0_LIMIT_US = 200;
constexpr uint64_t URMA_TIMEOUT_LOG_INVALID_U64 = std::numeric_limits<uint64_t>::max();
constexpr int URMA_TIMEOUT_LOG_INVALID_CQE_STATUS = std::numeric_limits<int>::min();
constexpr uint16_t URMA_TIMEOUT_LOG_INVALID_PORT_ID = std::numeric_limits<uint16_t>::max();
constexpr uint32_t URMA_TIMEOUT_LOG_INVALID_PORT_CHIP_ID = std::numeric_limits<uint32_t>::max();
constexpr int64_t URMA_TRACE_OFFSET_UNAVAILABLE = std::numeric_limits<int64_t>::min();
constexpr size_t URMA_CHIP_INFLIGHT_TRACKED_COUNT = 10;
constexpr size_t URMA_CHIP_INFLIGHT_LOG_BUFFER_SIZE = 320;
constexpr uint8_t URMA_AFFINITY_SRC_CHIP_MIN = 1;
constexpr uint8_t URMA_AFFINITY_SRC_CHIP_COUNT = 2;
constexpr uint8_t URMA_AFFINITY_SRC_CHIP_MAX = URMA_AFFINITY_SRC_CHIP_MIN + URMA_AFFINITY_SRC_CHIP_COUNT - 1;
// Routed data-plane clients carry no client entity id, so no loss notification reclaims their target
// jetties; sweep them once idle well beyond any live routing pattern.
constexpr std::chrono::seconds ORPHAN_CONN_TTL{600};
constexpr std::chrono::seconds ORPHAN_SWEEP_INTERVAL{60};
constexpr size_t ORPHAN_SWEEP_BATCH = 2048;
constexpr uint32_t ORPHAN_SWEEP_LOCK_WAIT_MS = 100;

int64_t GetTraceOffsetUs(uint64_t timestampUs, uint64_t postUs)
{
    if (timestampUs == URMA_TIMEOUT_LOG_INVALID_U64 || postUs == URMA_TIMEOUT_LOG_INVALID_U64) {
        return URMA_TRACE_OFFSET_UNAVAILABLE;
    }
    if (timestampUs == 0 || postUs == 0) {
        return 0;
    }
    if (timestampUs >= postUs) {
        const auto offsetUs = timestampUs - postUs;
        return offsetUs > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
                   ? std::numeric_limits<int64_t>::max()
                   : static_cast<int64_t>(offsetUs);
    }
    const auto offsetUs = postUs - timestampUs;
    return offsetUs > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
               ? std::numeric_limits<int64_t>::min()
               : -static_cast<int64_t>(offsetUs);
}

struct ChipPath {
    uint8_t sendChipId;
    uint32_t portChipId;
    uint8_t dstChipId;
};

std::ostream &operator<<(std::ostream &stream, const ChipPath &chipPath)
{
    stream << static_cast<uint32_t>(chipPath.sendChipId);
    if (chipPath.portChipId != URMA_TIMEOUT_LOG_INVALID_PORT_CHIP_ID && chipPath.portChipId != chipPath.sendChipId) {
        stream << "[" << chipPath.portChipId << "]";
    }
    return stream << "->" << static_cast<uint32_t>(chipPath.dstChipId);
}
constexpr uint64_t URMA_RECOVERY_PROBE_SEGMENT_SIZE = 4096;
constexpr uint64_t URMA_FIRST_WRITE_CHUNK_INDEX = 1;
constexpr uint64_t URMA_SECOND_WRITE_CHUNK_INDEX = 2;
constexpr const char *URMA_ELAPSED_THREAD_SCHED_SUGGEST = "check OS scheduling overhead";
constexpr const char *URMA_ELAPSED_POLL_JFC_SUGGEST = "check URMA";
constexpr const char *URMA_ELAPSED_NOTIFY_SUGGEST = "check OS scheduling overhead";
constexpr const char *URMA_ERROR_SUGGEST = "check URMA";

enum class UrmaErrorHandlePolicy {
    DEFAULT,  // just report error
    RECREATE_JETTY,
};

UrmaErrorHandlePolicy GetUrmaErrorHandlePolicy(int statusCode)
{
#ifndef BONDP_USER_CTL_SET_CTX_CFG
    if (statusCode == URMA_REMOTE_ACK_TIMEOUT_STATUS) {
        return UrmaErrorHandlePolicy::RECREATE_JETTY;
    }
#else
    (void)statusCode;
#endif
    return UrmaErrorHandlePolicy::DEFAULT;
}
Status BuildRemoteJetty(const UrmaJfrInfo &info, urma_rjetty_t &remoteJetty)
{
    urma_eid_t eid{};
    RETURN_IF_NOT_OK(UrmaManager::StrToEid(info.eid, eid));
    remoteJetty.jetty_id.eid = eid;
    remoteJetty.jetty_id.uasid = info.uasid;
    remoteJetty.jetty_id.id = info.jfrId;
    remoteJetty.trans_mode = URMA_TM_RM;
    remoteJetty.type = URMA_JETTY;
    remoteJetty.tp_type = URMA_CTP;
    remoteJetty.flag.value = 0;
    return Status::OK();
}

}  // namespace

// The 40-bit space far exceeds the supported number of concurrent in-flight requests.
// In normal operation, an earlier request is retired long before the counter wraps,
// so wraparound does not cause an active request-ID collision.
constexpr uint64_t URMA_EFFECTIVE_REQUEST_ID_WIDTH = 40;
constexpr uint64_t URMA_EFFECTIVE_REQUEST_ID_MASK = (1ULL << URMA_EFFECTIVE_REQUEST_ID_WIDTH) - 1;

UrmaManager &UrmaManager::Instance()
{
    static UrmaManager manager;
    return manager;
}

UrmaManager::UrmaManager()
{
    VLOG(RPC_LOG_LEVEL) << "UrmaManager::UrmaManager()";
    // Zero the whole flag word before setting individual bitfields.
    // Setting only .bs.xxx members leaves uninitialized bits in the rest of the
    // word (other bitfields / padding / reserved), which become heap garbage
    // under bazel -O2 and can cause URMA driver crashes. Same pattern as Issue #12.
    registerSegmentFlag_.value = 0;
    importSegmentFlag_.value = 0;
    registerSegmentFlag_.bs.token_policy = URMA_TOKEN_PLAIN_TEXT;
    registerSegmentFlag_.bs.token_id_valid = URMA_TOKEN_ID_INVALID;
    LOG(INFO) << "registerSegmentFlag_.token_id_valid=" << URMA_TOKEN_ID_INVALID;
    registerSegmentFlag_.bs.cacheable = URMA_NON_CACHEABLE;
    registerSegmentFlag_.bs.reserved = 0;

    importSegmentFlag_.bs.cacheable = URMA_NON_CACHEABLE;
    importSegmentFlag_.bs.mapping = URMA_SEG_NOMAP;
    importSegmentFlag_.bs.reserved = 0;

    registerSegmentFlag_.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE | URMA_ACCESS_ATOMIC;
    importSegmentFlag_.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE | URMA_ACCESS_ATOMIC;
    localSegmentMap_ = std::make_unique<UrmaLocalSegmentMap>();
    urmaResource_ = std::make_unique<UrmaResource>();
    srcChipInflightWrCounts_ = std::vector<SrcChipInflightCounter>(URMA_CHIP_INFLIGHT_TRACKED_COUNT);
    for (auto &count : srcChipInflightWrCounts_) {
        count.value.store(0, std::memory_order_relaxed);
    }
    srcChipWriteCounts_ = std::vector<std::atomic<uint64_t>>(URMA_CHIP_INFLIGHT_TRACKED_COUNT);
    dstChipWriteCounts_ = std::vector<std::atomic<uint64_t>>(URMA_CHIP_INFLIGHT_TRACKED_COUNT);
    for (auto &count : srcChipWriteCounts_) {
        count.store(0, std::memory_order_relaxed);
    }
    for (auto &count : dstChipWriteCounts_) {
        count.store(0, std::memory_order_relaxed);
    }
}

UrmaManager::~UrmaManager()
{
    Stop();
    VLOG(RPC_LOG_LEVEL) << "UrmaManager::~UrmaManager()";
    if (urmaResource_ != nullptr) {
        urmaResource_->Clear([this](bool providerCleanupDeferred) {
            if (providerCleanupDeferred) {
                // The provider could still reference registered buffers and imported handles.
                static NoDestructor<std::unique_ptr<UrmaLocalSegmentMap>> retainedSegments;
                static NoDestructor<TbbUrmaConnectionMap> retainedConnections;
                *retainedSegments = std::move(localSegmentMap_);
                retainedConnections->swap(urmaConnectionMap_);
            } else {
                urmaConnectionMap_.clear();
                localSegmentMap_.reset();
            }
            localJettyMap_.clear();
            tbbEventMap_.clear();
        });
    }
    if (urmaResource_ == nullptr || !urmaResource_->IsProviderCleanupDeferred()) {
        if (ownsRuntime_) {
            LOG_IF_ERROR(UrmaUninit(), "URMA teardown");
        }
        if (recoveryProbeBuffer_ != nullptr) {
            munmap(recoveryProbeBuffer_, URMA_RECOVERY_PROBE_SEGMENT_SIZE);
        }
        if (recoveryProbeSourceBuffer_ != nullptr) {
            munmap(recoveryProbeSourceBuffer_, URMA_RECOVERY_PROBE_SEGMENT_SIZE);
        }
    }
    VLOG(RPC_LOG_LEVEL) << "UrmaManager::~UrmaManager() done";
}

Status UrmaManager::Stop()
{
    std::shared_ptr<UbPortHealthMonitor> portHealthMonitor;
    {
        std::lock_guard<std::mutex> lock(clientPortHealthMutex_);
        portHealthStopping_ = true;
        portHealthMonitor = std::atomic_exchange_explicit(
            &clientPortHealthMonitor_, std::shared_ptr<UbPortHealthMonitor>{}, std::memory_order_acq_rel);
    }
    if (portHealthMonitor != nullptr) {
        portHealthMonitor->Stop();
    }
    // Close every admission gate while poll is still alive. We deliberately fail closed during
    // teardown if a provider flush cannot be observed; deleting a possibly live Jetty is unsafe.
    if (urmaResource_ != nullptr) {
        urmaResource_->BeginShutdown();
        urmaResource_->WaitForPostPermitsDrained();
    }
    {
        std::lock_guard<std::mutex> lock(orphanSweepMutex_);
        serverStop_ = true;
    }
    orphanSweepCv_.notify_all();
    if (orphanSweepThread_ && orphanSweepThread_->joinable()) {
        orphanSweepThread_->join();
        orphanSweepThread_.reset();
    }
    if (perfThread_ && perfThread_->joinable()) {
        LOG(INFO) << "Waiting for Perf thread to exit";
        perfThread_->join();
        perfThread_.reset();
    }
    if (serverEventThread_ && serverEventThread_->joinable()) {
        LOG(INFO) << "Waiting for Event thread to exit";
        serverEventThread_->join();
        serverEventThread_.reset();
    }
    aeHandler_.Stop();
    ClearRetainedTimeoutEvents();
    return Status::OK();
}

void UrmaManager::StartOrphanSweepThread(std::chrono::seconds interval)
{
    orphanSweepThread_ = std::make_unique<std::thread>(&UrmaManager::OrphanSweepThreadMain, this, interval);
}

void UrmaManager::OrphanSweepThreadMain(std::chrono::seconds interval)
{
    std::unique_lock<std::mutex> lock(orphanSweepMutex_);
    while (!serverStop_.load(std::memory_order_acquire)) {

        if (orphanSweepCv_.wait_for(lock, interval, [this] { return serverStop_.load(std::memory_order_acquire); })) {
            break;
        }
        lock.unlock();
        SweepOrphanClientConnections(static_cast<uint64_t>(GetSteadyClockTimeStampMs()), true);
        lock.lock();
    }
}

Status UrmaManager::GetUrmaDeviceName(std::vector<std::string> &candidates, int &eidIndex)
{
    std::string configuredName = RuntimeConfig().device_name;
    eidIndex = RuntimeConfig().eid_index;
    if (configuredName.empty()) {
        RETURN_STATUS(K_INVALID, "URMA device name is empty");
    }
    RETURN_IF_NOT_OK(UrmaGetEffectiveDevices(configuredName, candidates));
    LOG(INFO) << FormatString("Got %zu urma device candidate(s)", candidates.size());
    return Status::OK();
}

Status UrmaManager::Init(const FastUbTransportConfig &config)
{
    InitState expected = InitState::UNINITIALIZED;
    if (initState_.compare_exchange_strong(expected, INITIALIZING)) {
        LOG(INFO) << "UrmaManager initializing local URMA resources"
                  << (hostport.Empty() ? "" : FormatString(", hostport = %s", hostport.ToString()));
    } else {
        // Initialization is already in progress or done by other thread, just wait for it to be done.
        waitInit_.Wait();
        return initState_ == INITIALIZED ? Status::OK() : Status(K_URMA_ERROR, "UrmaManager initialization failed");
    }
    bool needRollback = true;
    Raii rollback([this, &needRollback]() {
        if (needRollback) {
            Stop();
            urmaResource_->Clear();
            if (ownsRuntime_ && !urmaResource_->IsProviderCleanupDeferred()) {
                LOG_IF_ERROR(UrmaUninit(), "URMA initialization rollback");
                ownsRuntime_ = false;
            }
            initState_ = DISABLED;
        }
        waitInit_.Set();
    });
    ConfigureRuntime(config);
    ubNumaAffinityEnabled_ = config.numa_affinity;
    ubNumaInflightWrDiffThreshold_ = config.numa_inflight_threshold;
    const HostPort hostport(config.host, config.port);
    RETURN_IF_NOT_OK(UrmaInit());
    ownsRuntime_ = true;
    std::vector<std::string> candidates;
    int eidIndex = -1;
    RETURN_IF_NOT_OK(GetUrmaDeviceName(candidates, eidIndex));
    // Try each candidate device in order. UrmaResource::Init starts with Clear() (urma_resource.cpp), so a failed
    // attempt on one device is torn down before the next candidate is tried; the first device whose Init succeeds is
    // used. This lets a bare-metal worker start when its default bonding device (EID 0) is occupied by a container.
    Status lastErr(K_RUNTIME_ERROR, "No URMA device candidate available");
    for (size_t i = 0; i < candidates.size(); i++) {
        const std::string &candidate = candidates[i];
        LOG(INFO) << FormatString("Trying URMA device candidate[%zu/%zu]: %s", i + 1, candidates.size(), candidate);
        urma_device_t *device = nullptr;
        Status s = UrmaGetDeviceByName(candidate, device);
        if (!s.IsOk()) {
            lastErr = s;
            LOG(WARNING) << FormatString("UrmaGetDeviceByName failed for candidate %s: %s", candidate, s.GetMsg());
            continue;
        }
        int candEidIndex = eidIndex;
        if (candEidIndex < 0) {
            s = GetEidIndex(device, candEidIndex);
            if (!s.IsOk()) {
                lastErr = s;
                LOG(WARNING) << FormatString("GetEidIndex failed for device %s: %s", candidate, s.GetMsg());
                continue;
            }
        }
        const bool isBondingDevice = candidate.find("bonding", 0) == 0;
        s = urmaResource_->Init(device, candEidIndex, isBondingDevice);
        if (s.IsOk()) {
            LOG(INFO) << FormatString("UrmaResource::Init succeeded with device %s (eid index %d)", candidate,
                                      candEidIndex);
            lastErr = Status::OK();
            break;
        }
        LOG(WARNING) << FormatString("UrmaResource::Init failed for device %s: %s, trying next candidate", candidate,
                                     s.GetMsg());
        lastErr = s;
    }
    RETURN_IF_NOT_OK(lastErr);
    RETURN_IF_NOT_OK(InitLocalUrmaInfo(hostport));
    serverStop_ = false;
    serverEventThread_ = std::make_unique<std::thread>(&UrmaManager::ServerEventHandleThreadMain, this);
    aeHandler_.Init(urmaResource_.get());
    aeHandler_.Start(serverStop_);

    StartOrphanSweepThread(ORPHAN_SWEEP_INTERVAL);
    perfThread_ = std::make_unique<std::thread>(&UrmaManager::PerfThreadMain, this);
    initState_.store(INITIALIZED, std::memory_order_release);
    needRollback = false;
    return Status::OK();
}

Status UrmaManager::GetOrCreatePortHealthMonitor(std::shared_ptr<UbPortHealthMonitor> &monitor)
{
    std::lock_guard<std::mutex> lock(clientPortHealthMutex_);
    CHECK_FAIL_RETURN_STATUS(!portHealthStopping_, K_SHUTTING_DOWN, "URMA port health monitor is stopping");
    auto current = std::atomic_load_explicit(&clientPortHealthMonitor_, std::memory_order_acquire);
    if (current != nullptr) {
        monitor = std::move(current);
        return Status::OK();
    }
    CHECK_FAIL_RETURN_STATUS(urmaResource_ != nullptr && urmaResource_->GetContext() != nullptr, K_NOT_READY,
                             "URMA context is not initialized for port status query");
    auto provider = std::make_shared<UrmaPortStatusProvider>(urmaResource_->GetContext());
    current = std::make_shared<UbPortHealthMonitor>(std::move(provider), std::shared_ptr<IUbPortHealthObserver>{}, UbPortHealthOwner::WORKER);
    auto rc = current->Start();
    if (rc.IsError()) {
        return rc;
    }
    std::atomic_store_explicit(&clientPortHealthMonitor_, current, std::memory_order_release);
    monitor = std::move(current);
    return Status::OK();
}

void UrmaManager::TriggerClientPortHealthQuery()
{
    auto monitor = std::atomic_load_explicit(&clientPortHealthMonitor_, std::memory_order_acquire);
    if (monitor != nullptr) {
        monitor->TriggerRefresh();
    } else {
        LOG_EVERY_N(ERROR, K_URMA_ERROR_LOG_EVERY_N)
            << "Ignored client-local CQE 4 because the UB port health monitor is unavailable";
    }
}

Status UrmaManager::InitLocalUrmaInfo(const HostPort &hostport)
{
    localUrmaInfo_.eid = GetEid();
    localUrmaInfo_.uasid = GetUasid();
    localUrmaInfo_.localAddress = hostport;
    localUrmaInfo_.clientId = RuntimeConfig().connection_id;
    localUrmaInfo_.uniqueInstanceId = GetStringUuid();
    CHECK_FAIL_RETURN_STATUS(!localUrmaInfo_.uniqueInstanceId.empty(), K_RUNTIME_ERROR,
                             "Failed to read URMA instance ID");
    LOG(INFO) << "local urma info: " << localUrmaInfo_.ToString();
    return Status::OK();
}

Status UrmaManager::UrmaInit()
{
    LOG(INFO) << "UrmaManager::UrmaInit()";
    if (!urma_dlopen::Init()) {
        RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, "Failed to initialize URMA dlopen loader");
    }
    urma_init_attr_t urmaInitAttribute = { 0, 0 };
    urma_status_t ret = ds_urma_init(&urmaInitAttribute);
    if (ret != URMA_SUCCESS) {
        RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("Failed to urma init, ret = %d", ret));
    }
    LOG_IF_ERROR(RegisterUrmaLog(), "Failed to register URMA log callback");
    LOG(INFO) << "urma init success";
    return Status::OK();
}

Status UrmaManager::UrmaUninit()
{
    LOG(INFO) << "UrmaManager::UrmaUninit()";
    urma_status_t ret = ds_urma_uninit();
    if (ret != URMA_SUCCESS) {
        RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("Failed to urma uninit, ret = %d", ret));
    }
    LOG(INFO) << "urma uninit success";
    RETURN_IF_NOT_OK(UnRegisterUrmaLog());
    return Status::OK();
}

Status UrmaManager::RegisterUrmaLog()
{
    urmaLogCallback_ = [](int level, char *message) {
        // Provider messages can repeat once per call on a hot path (e.g. perf slot exhaustion logs on
        // every perf timestamp read). Throttle by severity so the first occurrence is still visible.
        // Slot exhaustion silently disables URMA latency instrumentation for the affected threads
        // (liburma URMA_PERF_THREAD_MAX_NUM). Flag it explicitly: otherwise the missing samples are
        // indistinguishable from "no traffic", and perf data from this process reads as complete.
        if (message != nullptr && strstr(message, "no available thread slot") != nullptr) {
            LOG_EVERY_N(ERROR, K_URMA_ERROR_LOG_EVERY_N)
                << "[URMA_PERF_INCOMPLETE] liburma ran out of perf thread slots: URMA latency instrumentation "
                   "is disabled for the affected threads, so URMA_ELAPSED/URMA_PERF data from this process is "
                   "partial. Original: " << message;
            return;
        }
        if (level <= (int)URMA_VLOG_LEVEL_ERR) {
            LOG(ERROR) << message;
        } else if (level <= (int)URMA_VLOG_LEVEL_NOTICE) {
            LOG(WARNING) << message;
        } else if (level <= (int)URMA_VLOG_LEVEL_INFO) {
            VLOG(1) << message;
        } else if (level <= (int)URMA_VLOG_LEVEL_DEBUG) {
            VLOG(RPC_LOG_LEVEL) << message;
        } else {
            VLOG(RPC_DEBUG_LOG_LEVEL) << message;
        }
    };

    urma_status_t ret = ds_urma_register_log_func(urmaLogCallback_);
    if (ret != URMA_SUCCESS) {
        urmaLogCallback_ = nullptr;
        RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("Failed to urma register log, ret = %d", ret));
    }
    LOG(INFO) << "urma register log success";
    return Status::OK();
}

Status UrmaManager::UnRegisterUrmaLog()
{
    if (!urmaLogCallback_) {
        return Status::OK();
    }
    urma_status_t ret = ds_urma_unregister_log_func();
    if (ret != URMA_SUCCESS) {
        RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("Failed to urma unRegister log, ret = %d", ret));
    }
    LOG(INFO) << "urma unRegister log success";
    urmaLogCallback_ = nullptr;
    return Status::OK();
}

int UrmaManager::CompareDeviceName(const std::string &urmaDevName, urma_device_t **devList, int devCount)
{
    for (int i = 0; i < devCount; i++) {
        if (devList[i] == nullptr) {
            LOG(ERROR) << FormatString("Got empty device index %d from devList.", i);
            continue;
        }
        if (strncmp(reinterpret_cast<const char *>(devList[i]->name), urmaDevName.c_str(), urmaDevName.length()) == 0) {
            return i;
        }
    }
    return -1;
}

Status UrmaManager::UrmaGetEffectiveDevices(const std::string &configuredName, std::vector<std::string> &candidates)
{
    LOG(INFO) << FormatString("Start UrmaGetEffectiveDevices() with %s", configuredName);
    int devNums = 0;
    urma_device_t **list = nullptr;
    list = ds_urma_get_device_list(&devNums);
    if (list == nullptr) {
        RETURN_STATUS_LOG_ERROR(K_RUNTIME_ERROR,
                                FormatString("Got empty[%d] ub device list with errno = %d", devNums, errno));
    }
    // The configured name (env or default) is tried first to honor operator intent and preserve the previous
    // default behavior when its device is available.
    int index = CompareDeviceName(configuredName, list, devNums);
    if (index >= 0) {
        candidates.emplace_back(reinterpret_cast<const char *>(list[index]->name));
    }
    // Then collect every bonding device as a fallback for the bare-metal case where the first device is occupied
    // by a container (its EID 0 is unavailable, so UrmaResource::Init fails and the next candidate is tried).
    const std::string prefixName = "bonding";
    for (int i = 0; i < devNums; i++) {
        if (list[i] == nullptr) {
            LOG(ERROR) << FormatString("Got empty device index %d from devList.", i);
            continue;
        }
        if (strncmp(reinterpret_cast<const char *>(list[i]->name), prefixName.c_str(), prefixName.length()) == 0) {
            std::string name = reinterpret_cast<const char *>(list[i]->name);
            if (std::find(candidates.begin(), candidates.end(), name) == candidates.end()) {
                candidates.emplace_back(std::move(name));
            }
        }
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(!candidates.empty(), K_RUNTIME_ERROR, "Cannot get effective bonding device");
    return Status::OK();
}

Status UrmaManager::UrmaGetDeviceByName(const std::string &deviceName, urma_device_t *&urmaDevice)
{
    LOG(INFO) << "UrmaManager::UrmaGetDeviceByName()";
    urmaDevice = ds_urma_get_device_by_name(const_cast<char *>(deviceName.c_str()));
    if (urmaDevice) {
        LOG(INFO) << "urma get device by name success";
        return Status::OK();
    }
    RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("Failed to urma get device by name, errno = %d", errno));
}

Status UrmaManager::UrmaGetEidList(urma_device_t *&urmaDevice, urma_eid_info_t *&eidList, uint32_t &eidCount)
{
    LOG(INFO) << "UrmaManager::UrmaGetEidList()";
    eidList = ds_urma_get_eid_list(urmaDevice, &eidCount);
    if (eidList) {
        LOG(INFO) << "urma get eid list success";
        return Status::OK();
    }
    RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("Failed to urma get eid list, errno = %d", errno));
}

Status UrmaManager::GetEidIndex(urma_device_t *&urmaDevice, int &eidIndex)
{
    LOG(INFO) << "UrmaManager::GetEidIndex()";
    urma_eid_info_t *eidList = nullptr;
    uint32_t eidCount = 0;
    eidIndex = -1;

    RETURN_IF_NOT_OK(UrmaGetEidList(urmaDevice, eidList, eidCount));

    Raii freeEidList([&eidList]() {
        if (eidList) {
            ds_urma_free_eid_list(eidList);
        }
    });

    if (eidCount > 0) {
        eidIndex = eidList[0].eid_index;
        return Status::OK();
    }
    RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, "Failed to get eid index for device");
}

std::string UrmaManager::GetEid()
{
    return EidToStr(urmaResource_->GetContext()->eid);
};

uint64_t UrmaManager::GetUasid()
{
    return urmaResource_->GetContext()->uasid;
};

Status UrmaManager::GetOrCreateLocalJetty(const std::string &key, uint32_t &jettyId, JettyType jettyType)
{
    if (jettyType == JettyType::RECV) {
        std::shared_ptr<UrmaJetty> jetty;
        RETURN_IF_NOT_OK(urmaResource_->GetOrCreateSharedRecvJetty(jetty));
        jettyId = jetty->GetJettyId();
        LOG(INFO) << "Using shared recv Jetty id " << jettyId << " for " << key;
        return Status::OK();
    }

    const std::string &jettyCacheKey = key;
    TbbJettyMap::accessor accessor;
    auto inserted = localJettyMap_.insert(accessor, jettyCacheKey);
    if (!inserted && accessor->second != nullptr && accessor->second->IsValid()) {
        // Reuse existing Jetty for this target node (e.g. reconnection)
        jettyId = accessor->second->GetJettyId();
        LOG(INFO) << "Reusing local Jetty id " << jettyId << " for " << jettyCacheKey;
        return Status::OK();
    }
    if (!inserted && accessor->second != nullptr) {
        LOG(WARNING) << "Discard invalid local Jetty id " << accessor->second->GetJettyId() << " for " << jettyCacheKey;
        accessor->second.reset();
    }
    std::shared_ptr<UrmaJetty> jetty;
    auto rc = urmaResource_->CreateJetty(jetty, jettyType);
    if (rc.IsError()) {
        localJettyMap_.erase(accessor);
        return rc;
    }
    jettyId = jetty->GetJettyId();
    accessor->second = std::move(jetty);
    LOG(INFO) << "Created local Jetty id " << jettyId << " for " << jettyCacheKey
              << ", jettyType=" << (jettyType == JettyType::SEND ? "SEND" : "RECV");
    return Status::OK();
}

Status UrmaManager::GetLocalJetty(const std::string &key, std::shared_ptr<UrmaJetty> &jetty, JettyType jettyType)
{
    if (jettyType == JettyType::RECV) {
        RETURN_IF_NOT_OK_APPEND_MSG(urmaResource_->GetOrCreateSharedRecvJetty(jetty),
                                    FormatString("Failed to get shared recv Jetty for %s", key.c_str()));
        return Status::OK();
    }

    const std::string &jettyCacheKey = key;
    TbbJettyMap::const_accessor accessor;
    if (!localJettyMap_.find(accessor, jettyCacheKey) || accessor->second == nullptr) {
        RETURN_STATUS(K_URMA_NEED_CONNECT, FormatString("Local jetty not found for %s", jettyCacheKey.c_str()));
    }
    if (!accessor->second->IsValid()) {
        RETURN_STATUS(K_URMA_NEED_CONNECT, FormatString("Local jetty is invalid for %s", jettyCacheKey.c_str()));
    }
    jetty = accessor->second;
    return Status::OK();
}

Status UrmaManager::AcquireRecvTarget(uint64_t segAddress, uint64_t segSize, const std::string &address,
                                      UrmaRecvTargetLease &lease)
{
    lease.Reset();
    RETURN_IF_NOT_OK(GetOrRegisterSegment(segAddress, segSize, lease.segmentAccessor_));

    HostPort remoteSenderAddr;
    RETURN_IF_NOT_OK(remoteSenderAddr.ParseString(address));
    std::string remoteConnectionId = remoteSenderAddr.ToString();

    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor connectionAccessor;
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        urmaConnectionMap_.find(connectionAccessor, remoteConnectionId) && connectionAccessor->second != nullptr,
        K_URMA_NEED_CONNECT,
        FormatString("[AcquireRecvTarget] No exchanged URMA connection for %s; cannot use exchanged recv Jetty",
                     remoteConnectionId));
    connectionAccessor.release();

    std::shared_ptr<UrmaJetty> recvJetty;
    RETURN_IF_NOT_OK_APPEND_MSG(
        urmaResource_->GetOrCreateSharedRecvJetty(recvJetty),
        FormatString("[AcquireRecvTarget] Failed to get shared recv Jetty for %s", remoteConnectionId));

    lease.postPermit_ = recvJetty->TryAcquirePostPermit();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        lease.postPermit_, K_URMA_TRY_AGAIN,
        FormatString("[AcquireRecvTarget] Shared recv Jetty is closing for %s", remoteConnectionId));
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        lease.TargetJetty() != nullptr, K_RUNTIME_ERROR,
        FormatString("[AcquireRecvTarget] Shared recv Jetty raw handle is null for %s", remoteConnectionId));
    lease.targetJfr_ = recvJetty->SharedJfrRaw();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        lease.TargetJfr() != nullptr, K_RUNTIME_ERROR,
        FormatString("[AcquireRecvTarget] Shared recv Jetty JFR is null for %s", remoteConnectionId));
    return Status::OK();
}

Status UrmaManager::RegisterSegment(const uint64_t &segAddress, const uint64_t &segSize)
{
    UrmaLocalSegmentMap::const_accessor constAccessor;
    RETURN_IF_NOT_OK(GetOrRegisterSegment(segAddress, segSize, constAccessor));
    return Status::OK();
}

Status UrmaManager::GetRecoveryProbeSegmentInfo(uint64_t &segmentAddress, uint64_t &dataOffset)
{
    RETURN_IF_NOT_OK(GetOrCreateRecoveryProbeBuffer(recoveryProbeBuffer_, recoveryProbeMutex_, "destination"));
    segmentAddress = reinterpret_cast<uint64_t>(recoveryProbeBuffer_);
    dataOffset = 0;
    return Status::OK();
}

Status UrmaManager::GetRecoveryProbeSourceInfo(uint64_t &segmentAddress, uint64_t &segmentSize, uint64_t &dataAddress)
{
    RETURN_IF_NOT_OK(GetOrCreateRecoveryProbeBuffer(recoveryProbeSourceBuffer_, recoveryProbeSourceMutex_, "source"));
    segmentAddress = reinterpret_cast<uint64_t>(recoveryProbeSourceBuffer_);
    segmentSize = URMA_RECOVERY_PROBE_SEGMENT_SIZE;
    dataAddress = segmentAddress;
    return Status::OK();
}

Status UrmaManager::GetOrCreateRecoveryProbeBuffer(void *&probeBuffer, std::mutex &mutex, const std::string &purpose)
{
    std::lock_guard<std::mutex> lock(mutex);
    RETURN_OK_IF_TRUE(probeBuffer != nullptr);
    void *buffer =
        mmap(nullptr, URMA_RECOVERY_PROBE_SEGMENT_SIZE, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    CHECK_FAIL_RETURN_STATUS(buffer != MAP_FAILED, K_OUT_OF_MEMORY,
                             FormatString("Failed to allocate Worker URMA recovery probe %s segment", purpose));
    Status rc = RegisterSegment(reinterpret_cast<uint64_t>(buffer), URMA_RECOVERY_PROBE_SEGMENT_SIZE);
    if (rc.IsError()) {
        LOG_IF(ERROR, munmap(buffer, URMA_RECOVERY_PROBE_SEGMENT_SIZE) != 0)
            << "Failed to unmap Worker URMA recovery probe " << purpose << " segment: " << StrErr(errno);
        return rc;
    }
    probeBuffer = buffer;
    return Status::OK();
}

Status UrmaManager::GetSegmentInfo(UrmaHandshakeReqPb &handshakeReq)
{
    // Traverse the list of local registered segments.
    std::unique_lock<std::shared_timed_mutex> l(localMapMutex_);
    for (auto iter = localSegmentMap_->begin(); iter != localSegmentMap_->end(); iter++) {
        CHECK_FAIL_RETURN_STATUS(iter->second != nullptr, K_RUNTIME_ERROR, "Local segment is null");
        auto *segInfo = handshakeReq.add_seg_infos();
        auto segPb = segInfo->mutable_seg();
        UrmaSeg::ToProto(iter->second->Raw()->seg, *segPb);

        urma_seg_t *segCtx = nullptr;
        uint32_t segCtxSize = 0;
        urma_status_t urmaStatus = ds_urma_get_seg_ctx(iter->second->Raw(), &segCtx, &segCtxSize);
        if (urmaStatus == URMA_SUCCESS && segCtx != nullptr && segCtxSize > 0) {
            segInfo->mutable_seg_ctx()->set_seg_blob(reinterpret_cast<const char *>(segCtx), segCtxSize);
            ds_urma_put_seg_ctx(segCtx);
            LOG(INFO) << "[URMA_CONNECT] Got delegated seg context, va=" << iter->second->Raw()->seg.ubva.va
                      << ", length=" << segCtxSize;
        } else {
            LOG(WARNING) << "[URMA_CONNECT] Failed to get delegated seg context, va="
                         << iter->second->Raw()->seg.ubva.va << ", status=" << urmaStatus;
        }
        LOG(INFO) << "local seg info: " << UrmaSeg::ToString(iter->second->Raw()->seg);
    }
    return Status::OK();
}

Status UrmaManager::GetSegmentInfo(uint64_t segmentAddress, UrmaImportSegmentPb &segmentInfo)
{
    std::shared_lock<std::shared_timed_mutex> lock(localMapMutex_);
    UrmaLocalSegmentMap::const_accessor accessor;
    CHECK_FAIL_RETURN_STATUS(localSegmentMap_->find(accessor, segmentAddress), K_NOT_FOUND,
                             "Local recovery probe segment is not registered");
    CHECK_FAIL_RETURN_STATUS(accessor->second != nullptr, K_RUNTIME_ERROR, "Local segment is null");
    auto *rawSegment = accessor->second->Raw();
    UrmaSeg::ToProto(rawSegment->seg, *segmentInfo.mutable_seg());

    urma_seg_t *segmentContext = nullptr;
    uint32_t segmentContextSize = 0;
    urma_status_t urmaStatus = ds_urma_get_seg_ctx(rawSegment, &segmentContext, &segmentContextSize);
    if (urmaStatus == URMA_SUCCESS && segmentContext != nullptr && segmentContextSize > 0) {
        segmentInfo.mutable_seg_ctx()->set_seg_blob(reinterpret_cast<const char *>(segmentContext),
                                                    segmentContextSize);
        ds_urma_put_seg_ctx(segmentContext);
        LOG(INFO) << "[URMA_CONNECT] Got delegated recovery segment context, va=" << rawSegment->seg.ubva.va
                  << ", length=" << segmentContextSize;
    } else {
        LOG(WARNING) << "[URMA_CONNECT] Failed to get delegated recovery segment context, va="
                     << rawSegment->seg.ubva.va << ", status=" << urmaStatus;
    }
    return Status::OK();
}

Status UrmaManager::GetSegmentInfo(UrmaHandshakeRspPb &handshakeRsp)
{
    std::unique_lock<std::shared_timed_mutex> l(localMapMutex_);
    for (auto iter = localSegmentMap_->begin(); iter != localSegmentMap_->end(); iter++) {
        CHECK_FAIL_RETURN_STATUS(iter->second != nullptr, K_RUNTIME_ERROR, "Local segment is null");
        auto *segInfo = handshakeRsp.mutable_hand_shake()->add_seg_infos();
        auto segPb = segInfo->mutable_seg();
        UrmaSeg::ToProto(iter->second->Raw()->seg, *segPb);

        urma_seg_t *segCtx = nullptr;
        uint32_t segCtxSize = 0;
        urma_status_t urmaStatus = ds_urma_get_seg_ctx(iter->second->Raw(), &segCtx, &segCtxSize);
        if (urmaStatus == URMA_SUCCESS && segCtx != nullptr && segCtxSize > 0) {
            segInfo->mutable_seg_ctx()->set_seg_blob(reinterpret_cast<const char *>(segCtx), segCtxSize);
            ds_urma_put_seg_ctx(segCtx);
            LOG(INFO) << "[URMA_CONNECT] Got delegated seg context (rsp), va=" << iter->second->Raw()->seg.ubva.va
                      << ", length=" << segCtxSize;
        } else {
            LOG(WARNING) << "[URMA_CONNECT] Failed to get delegated seg context (rsp), va="
                         << iter->second->Raw()->seg.ubva.va << ", status=" << urmaStatus;
        }
        LOG(INFO) << "local seg info (rsp): " << UrmaSeg::ToString(iter->second->Raw()->seg);
    }
    return Status::OK();
}

Status UrmaManager::GetOrRegisterSegment(const uint64_t &segAddress, const uint64_t &segSize,
                                         UrmaLocalSegmentMap::const_accessor &constAccessor)
{
    RETURN_IF_NOT_OK(ValidateRemoteSpan(segAddress, segSize, 0, segSize));
    std::shared_lock<std::shared_timed_mutex> l(localMapMutex_);
    if (!localSegmentMap_->find(constAccessor, segAddress)) {
        UrmaLocalSegmentMap::accessor accessor;
        if (localSegmentMap_->insert(accessor, segAddress)) {
            auto rc = UrmaLocalSegment::Register(urmaResource_->GetContext(), segAddress, segSize,
                                                 urmaResource_->GetUrmaToken(), registerSegmentFlag_, accessor->second);
            if (rc.IsError()) {
                localSegmentMap_->erase(accessor);
                return rc;
            }
        }
        accessor.release();
        // Switch to const accessor so it does not block the others.
        CHECK_FAIL_RETURN_STATUS(localSegmentMap_->find(constAccessor, segAddress), K_RUNTIME_ERROR,
                                 "Failed to operate on local segment map.");
    }
    CHECK_FAIL_RETURN_STATUS(constAccessor->second != nullptr
                                 && constAccessor->second->Raw()->seg.len == segSize,
                             K_INVALID, "Registered URMA segment does not match the requested size");
    return Status::OK();
}

Status UrmaManager::PerfThreadMain()
{
    // This is a startup-only flag. Disabled diagnostics must not invoke the provider's perf APIs.
    const bool enabled = RuntimeConfig().enable_urma_perf;
    LOG(INFO) << "[URMA_PERF_CONTROL] enabled=" << static_cast<int>(enabled);
    RETURN_OK_IF_TRUE(!enabled);

    constexpr uint32_t perfBufferLen = 16 * 1024;
    constexpr int sleepIntervalMs = 10;

    while (!serverStop_.load()) {
        urma_status_t ret = ds_urma_start_perf();
        if (ret != URMA_SUCCESS) {
            LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N) << "[URMA_PERF] Failed to start perf, ret = " << ret;
        }

        Timer timer;
        while (timer.ElapsedMilliSecond() < RuntimeConfig().urma_perf_interval_ms && !serverStop_) {
            std::this_thread::sleep_for(std::chrono::milliseconds(sleepIntervalMs));
        }

        if (ret != URMA_SUCCESS) {
            continue;
        }

        ret = ds_urma_stop_perf();
        if (ret != URMA_SUCCESS) {
            LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N) << "[URMA_PERF] Failed to stop perf, ret = " << ret;
            continue;
        }

        uint32_t len = perfBufferLen;
        std::vector<char> buffer(len);
        ret = ds_urma_get_perf_info(buffer.data(), &len);
        if (ret != URMA_SUCCESS) {
            LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N) << "[URMA_PERF] Failed to get perf info, ret = " << ret;
            continue;
        }
        if (len > 0) {
            std::string msg(buffer.data(), len - 1);
            LOG(INFO) << "[URMA_PERF]:\n" << msg;
        }
    }

    return Status::OK();
}

Status UrmaManager::ServerEventHandleThreadMain()
{
    // describe the most recent sleep before polling, including when the next
    // PollJfcWait invocation gets a completion without sleeping first.
    UrmaWriteTrace pollTrace;
    // Run this method until serverStop is called.
    while (!serverStop_.load()) {
        std::unordered_set<uint64_t> successCompletedReqs;
        std::unordered_map<uint64_t, int> failedCompletedReqs;
        Status rc = PollJfcWait(urmaResource_->GetJfc(), MAX_POLL_JFC_TRY_CNT, successCompletedReqs,
                                failedCompletedReqs, pollTrace);
        if (rc.IsError() && rc.GetCode() != K_TRY_AGAIN) {
            LOG_EVERY_N(ERROR, K_URMA_ERROR_LOG_EVERY_N)
                << "[URMA_POLL_ERROR] PollJfcWait failed: " << rc.ToString()
                << ", successCount=" << successCompletedReqs.size() << ", failedCount=" << failedCompletedReqs.size();
        }

        // push it into request set
        // we do not need lock for finishedRequests_ as its accessed only by single thread
        if (successCompletedReqs.size()) {
            finishedRequests_.insert(successCompletedReqs.begin(), successCompletedReqs.end());
        }
        if (failedCompletedReqs.size()) {
            failedRequests_.insert(failedCompletedReqs.begin(), failedCompletedReqs.end());
            for (const auto &kv : failedCompletedReqs) {
                finishedRequests_.insert(kv.first);
            }
        }
        // notify threads waiting on any finishedRequests
        CheckAndNotify(pollTrace);
    }
    return Status::OK();
}

Status UrmaManager::CheckAndNotify(const UrmaWriteTrace &pollTrace)
{
    const auto nextPruneMs = nextRetainedTimeoutPruneMs_.load(std::memory_order_acquire);
    if (nextPruneMs != 0) {
        const auto nowMs = static_cast<uint64_t>(GetSteadyClockTimeStampMs());
        if (nowMs >= nextPruneMs) {
            PruneRetainedTimeoutEvents(nowMs);
        }
    }
    // if no finished requests, no need to notify
    if (finishedRequests_.empty()) {
        return Status::OK();
    }

    // Iterate through the finishedRequests_ set and notify request threads
    Timer timer;
    auto count = finishedRequests_.size();
    for (auto it = finishedRequests_.begin(); it != finishedRequests_.end();) {
        auto requestId = *it;
        std::shared_ptr<UrmaEvent> event;
        // Get the event for request Id
        if (GetEvent(requestId, event).IsOk()) {
            event->SetPollTrace(pollTrace);
            auto failedIt = failedRequests_.find(requestId);
            int cqeStatus = 0;
            if (failedIt != failedRequests_.end()) {
                cqeStatus = failedIt->second;
                event->SetFailed(cqeStatus);
                failedRequests_.erase(failedIt);
            }
            // Business completion is independent from lane/WR accounting, which was already
            // settled by local_id while classifying this CQE.
            const auto disposition = event->NotifyAllAndGetDisposition();
            const bool retainedTimeout = disposition == UrmaEvent::CompletionDisposition::RETAINED_TIMEOUT;
            const bool retained = retainedTimeout && ConsumeRetainedTimeoutEvent(requestId);
            if (retainedTimeout || disposition == UrmaEvent::CompletionDisposition::DISCARDED_TIMEOUT) {
                DeleteEvent(requestId);
            }
            if (retained || (cqeStatus == URMA_REMOTE_ACK_TIMEOUT_STATUS &&
                             disposition == UrmaEvent::CompletionDisposition::WAKE_WAITER)) {
                DispatchObservedCompletion(event, cqeStatus, disposition, retained);
            }
            VLOG(1) << "[UrmaEventHandler] [urma_request_id:" << requestId << "] Notifying the request";
            // remove request id from finishedRequests_ set
            // we dont need lock for finishedRequests_ as its accessed only by single thread
            it = finishedRequests_.erase(it);
        } else {
            // The event may already be removed by waiter cleanup; drop this finished request id.
            failedRequests_.erase(requestId);
            it = finishedRequests_.erase(it);
        }
    }
    auto elapsedMs = timer.ElapsedMilliSecond();
    LOG_IF(INFO, elapsedMs > URMA_LOG_LIMIT_MS)
        << "[URMA_ELAPSED_NOTIFY]: urma_poll_jfc thread notify urma_post_jetty_send_wr thread wake up cost "
        << elapsedMs << "ms, cpuid: " << sched_getcpu() << ", count: " << count
        << ", suggest: " << URMA_ELAPSED_NOTIFY_SUGGEST;

    return Status::OK();
}

void UrmaManager::DeleteEvent(uint64_t requestId)
{
    tbbEventMap_.erase(requestId);

}

void UrmaManager::RegisterRetainedTimeoutEvent(uint64_t requestId)
{
    const uint64_t nowMs = GetSteadyClockTimeStampMs();
    PruneRetainedTimeoutEvents(nowMs);
    std::vector<uint64_t> evicted;
    {
        std::lock_guard<std::mutex> lock(retainedTimeoutMutex_);
        while (retainedTimeoutOrder_.size() >= MAX_RETAINED_TIMEOUT_EVENTS) {
            const auto oldest = retainedTimeoutOrder_.front();
            retainedTimeoutOrder_.pop_front();
            if (retainedTimeoutDeadlines_.erase(oldest) != 0) {
                evicted.emplace_back(oldest);
            }
        }
        const uint64_t expiresAtMs = nowMs + RETAINED_TIMEOUT_EVENT_TTL_MS;
        auto [iter, inserted] = retainedTimeoutDeadlines_.insert_or_assign(requestId, expiresAtMs);
        (void)iter;
        if (inserted) {
            retainedTimeoutOrder_.push_back(requestId);
        }
        const auto nextPruneMs = nextRetainedTimeoutPruneMs_.load(std::memory_order_relaxed);
        if (nextPruneMs == 0 || expiresAtMs < nextPruneMs) {
            nextRetainedTimeoutPruneMs_.store(expiresAtMs, std::memory_order_release);
        }
    }
    for (const auto eventId : evicted) {
        DeleteEvent(eventId);
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_RETAINED_EVENT_EVICTED] Evict oldest timed-out URMA Event, requestId=" << eventId
            << ", capacity=" << MAX_RETAINED_TIMEOUT_EVENTS;
    }
}

bool UrmaManager::ConsumeRetainedTimeoutEvent(uint64_t requestId)
{
    std::lock_guard<std::mutex> lock(retainedTimeoutMutex_);
    return retainedTimeoutDeadlines_.erase(requestId) != 0;
}

void UrmaManager::PruneRetainedTimeoutEvents(uint64_t nowMs)
{
    const auto nextPruneMs = nextRetainedTimeoutPruneMs_.load(std::memory_order_acquire);
    if (nextPruneMs == 0 || nowMs < nextPruneMs) {
        return;
    }
    std::vector<uint64_t> expired;
    {
        std::lock_guard<std::mutex> lock(retainedTimeoutMutex_);
        const auto lockedNextPruneMs = nextRetainedTimeoutPruneMs_.load(std::memory_order_relaxed);
        if (lockedNextPruneMs == 0 || nowMs < lockedNextPruneMs) {
            return;
        }
        while (!retainedTimeoutOrder_.empty()) {
            const auto requestId = retainedTimeoutOrder_.front();
            auto iter = retainedTimeoutDeadlines_.find(requestId);
            if (iter != retainedTimeoutDeadlines_.end() && iter->second > nowMs) {
                nextRetainedTimeoutPruneMs_.store(iter->second, std::memory_order_release);
                break;
            }
            retainedTimeoutOrder_.pop_front();
            if (iter != retainedTimeoutDeadlines_.end()) {
                expired.emplace_back(requestId);
                retainedTimeoutDeadlines_.erase(iter);
            }
        }
        if (retainedTimeoutOrder_.empty()) {
            nextRetainedTimeoutPruneMs_.store(0, std::memory_order_release);
        }
    }
    for (const auto requestId : expired) {
        DeleteEvent(requestId);
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_RETAINED_EVENT_EXPIRED] Delete timed-out URMA Event without completion, requestId="
            << requestId << ", ttlMs=" << RETAINED_TIMEOUT_EVENT_TTL_MS;
    }
}

void UrmaManager::ClearRetainedTimeoutEvents()
{
    std::vector<uint64_t> retained;
    {
        std::lock_guard<std::mutex> lock(retainedTimeoutMutex_);
        retained.reserve(retainedTimeoutDeadlines_.size());
        for (const auto &[requestId, deadline] : retainedTimeoutDeadlines_) {
            (void)deadline;
            retained.emplace_back(requestId);
        }
        retainedTimeoutDeadlines_.clear();
        retainedTimeoutOrder_.clear();
        nextRetainedTimeoutPruneMs_.store(0, std::memory_order_release);
    }
    for (const auto requestId : retained) {
        DeleteEvent(requestId);
    }
}

void UrmaManager::DispatchObservedCompletion(const std::shared_ptr<UrmaEvent> &event, int cqeStatus,
                                             UrmaEvent::CompletionDisposition disposition, bool retained)
{
    const auto &context = event->GetLateCompletionContext();
    const bool immediateAckTimeout = disposition == UrmaEvent::CompletionDisposition::WAKE_WAITER &&
                                     cqeStatus == URMA_REMOTE_ACK_TIMEOUT_STATUS && context.has_value() &&
                                     context->notifyRemoteAckTimeout;
    if (retained || immediateAckTimeout) {
        DispatchLateCompletion(event, cqeStatus);
    }
}

void UrmaManager::DispatchLateCompletion(const std::shared_ptr<UrmaEvent> &event, int cqeStatus)
{
    const bool isolationCompletion = cqeStatus == URMA_PORT_UNAVAILABLE_STATUS
                                     || cqeStatus == URMA_REMOTE_ACK_TIMEOUT_STATUS;
    if (event == nullptr || !isolationCompletion
        || !event->GetLateCompletionContext().has_value()) {
        return;
    }
    const auto &context = *event->GetLateCompletionContext();
    auto observer = context.observer.lock();
    if (observer == nullptr) {
        return;
    }
    UrmaLateCompletion completion{ event->GetRequestId(), cqeStatus, event->GetRemoteAddress(),
                                   event->GetRemoteInstanceId() };
    observer->OnLateUrmaCompletion(completion, context.ownerToken, context.peerToken);
}

Status UrmaManager::SealSendLaneLease(const std::shared_ptr<UrmaSendLaneLease> &laneLease)
{
    if (laneLease == nullptr) {
        return Status::OK();
    }
    return urmaResource_->SealActiveSendLane(laneLease);
}

Status UrmaManager::GetEvent(uint64_t requestId, std::shared_ptr<UrmaEvent> &event)
{
    TbbEventMap::accessor mapAccessor;
    if (tbbEventMap_.find(mapAccessor, requestId)) {
        event = mapAccessor->second;
        return Status::OK();
    }
    // Can happen if event is not yet inserted by sender thread.
    RETURN_STATUS(K_NOT_FOUND, FormatString("[urma_request_id:%zu] doesnt exist in event map", requestId));
}

Status UrmaManager::CreateEvent(uint64_t requestId, const std::shared_ptr<UrmaConnection> &connection,
                                const std::shared_ptr<UrmaSendLaneLease> &laneLease, const std::string &remoteAddress,
                                uint64_t dataSize, UrmaEvent::OperationType operationType,
                                std::atomic<int> *srcChipInflightCounter,
                                std::shared_ptr<EventWaiter> waiter, std::shared_ptr<UrmaEvent> *event,
                                std::optional<UrmaLateCompletionContext> lateCompletionContext,
                                bool observeGatherInflightDrain)
{
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(laneLease != nullptr, K_RUNTIME_ERROR, "URMA send lane lease is null");
    auto jetty = laneLease->GetJetty();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(jetty != nullptr, K_RUNTIME_ERROR, "URMA send lane Jetty is null");
    if (!jetty->IsValid()) {
        RETURN_STATUS(K_URMA_ERROR, "Urma jetty is invalid");
    }
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::URMA_INFLIGHT_WR_COUNT))
        .Observe(static_cast<int64_t>(tbbEventMap_.size()));
    TbbEventMap::accessor mapAccessor;
    auto res = tbbEventMap_.insert(mapAccessor, requestId);
    if (!res) {
        // If this happens that means requestId is duplicated.
        RETURN_STATUS_LOG_ERROR(K_DUPLICATED,
                                FormatString("[urma_request_id:%zu] already exists in event map", requestId));
    } else {
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            connection != nullptr, K_RUNTIME_ERROR,
            FormatString("[urma_request_id:%zu] Urma connection is null, remoteAddress=%s, op=%s", requestId,
                         remoteAddress, UrmaEvent::OperationTypeName(operationType)));
        mapAccessor->second = std::make_shared<UrmaEvent>(requestId, laneLease, remoteAddress,
                                                          connection->GetUrmaJfrInfo().uniqueInstanceId, dataSize,
                                                          operationType, srcChipInflightCounter, std::move(waiter),
                                                          std::move(lateCompletionContext),
                                                          observeGatherInflightDrain);
        if (event != nullptr) {
            *event = mapAccessor->second;
        }
    }
    return Status::OK();
}

const char *UrmaManager::GetSrcChipInflightWrCountsString() const
{
    static thread_local char buffer[URMA_CHIP_INFLIGHT_LOG_BUFFER_SIZE];
    size_t length = 0;
    buffer[length++] = '{';
    bool first = true;
    for (size_t i = 0; i < srcChipInflightWrCounts_.size(); ++i) {
        const auto count = srcChipInflightWrCounts_[i].value.load(std::memory_order_relaxed);
        if (count == 0) {
            continue;
        }
        const auto written =
            std::snprintf(buffer + length, sizeof(buffer) - length, "%s%zu:%d", first ? "" : ",", i, count);
        if (written < 0 || static_cast<size_t>(written) >= sizeof(buffer) - length) {
            break;
        }
        length += static_cast<size_t>(written);
        first = false;
    }
    std::snprintf(buffer + length, sizeof(buffer) - length, "}");
    return buffer;
}

std::atomic<int> *UrmaManager::GetSrcChipInflightWrCounter(uint8_t chipId)
{
    if (chipId == INVALID_CHIP_ID || chipId >= srcChipInflightWrCounts_.size()) {
        return nullptr;
    }
    return &srcChipInflightWrCounts_[chipId].value;
}

void UrmaManager::RecordNumaWriteChipCounts(uint8_t srcChipId, uint8_t dstChipId)
{
    if (srcChipId < srcChipWriteCounts_.size() && srcChipId != INVALID_CHIP_ID) {
        srcChipWriteCounts_[srcChipId].fetch_add(1, std::memory_order_relaxed);
    }
    if (dstChipId < dstChipWriteCounts_.size() && dstChipId != INVALID_CHIP_ID) {
        dstChipWriteCounts_[dstChipId].fetch_add(1, std::memory_order_relaxed);
    }
}

void UrmaManager::RecordNumaWriteSourceSwitchCount(uint8_t transmittedSrcChipId, uint8_t selectedSrcChipId)
{
    if (transmittedSrcChipId == URMA_AFFINITY_SRC_CHIP_MIN && selectedSrcChipId == URMA_AFFINITY_SRC_CHIP_MAX) {
        src1Src2WriteCount_.fetch_add(1, std::memory_order_relaxed);
    } else if (transmittedSrcChipId == URMA_AFFINITY_SRC_CHIP_MAX
               && selectedSrcChipId == URMA_AFFINITY_SRC_CHIP_MIN) {
        src2Src1WriteCount_.fetch_add(1, std::memory_order_relaxed);
    }
}

const char *UrmaManager::GetNumaWriteChipCountsString() const
{
    static thread_local char buffer[URMA_CHIP_INFLIGHT_LOG_BUFFER_SIZE];
    const auto src1 = srcChipWriteCounts_[URMA_AFFINITY_SRC_CHIP_MIN].load(std::memory_order_relaxed);
    const auto src2 = srcChipWriteCounts_[URMA_AFFINITY_SRC_CHIP_MAX].load(std::memory_order_relaxed);
    const auto dst1 = dstChipWriteCounts_[URMA_AFFINITY_SRC_CHIP_MIN].load(std::memory_order_relaxed);
    const auto dst2 = dstChipWriteCounts_[URMA_AFFINITY_SRC_CHIP_MAX].load(std::memory_order_relaxed);
    const auto src1Src2 = src1Src2WriteCount_.load(std::memory_order_relaxed);
    const auto src2Src1 = src2Src1WriteCount_.load(std::memory_order_relaxed);
    static constexpr char initialFormat[] =
        "{src1:%lu,src2:%lu,dst1:%lu,dst2:%lu,src1_src2:%lu,"
        "src2_src1:%lu";
    size_t length = static_cast<size_t>(
        std::snprintf(buffer, sizeof(buffer), initialFormat, src1, src2, dst1, dst2, src1Src2, src2Src1));
    for (size_t chipId = URMA_AFFINITY_SRC_CHIP_MAX + 1;
         chipId < srcChipWriteCounts_.size() && length < sizeof(buffer); ++chipId) {
        const auto srcCount = srcChipWriteCounts_[chipId].load(std::memory_order_relaxed);
        const auto dstCount = dstChipWriteCounts_[chipId].load(std::memory_order_relaxed);
        if (srcCount == 0 && dstCount == 0) {
            continue;
        }
        const auto written = std::snprintf(buffer + length, sizeof(buffer) - length, ",src%zu:%lu,dst%zu:%lu",
                                           chipId, srcCount, chipId, dstCount);
        if (written < 0 || static_cast<size_t>(written) >= sizeof(buffer) - length) {
            break;
        }
        length += static_cast<size_t>(written);
    }
    if (length < sizeof(buffer)) {
        std::snprintf(buffer + length, sizeof(buffer) - length, "}");
    }
    return buffer;
}

UrmaManager::SrcChipSelectionDecision UrmaManager::BuildSrcChipSelectionDecision(uint8_t transmittedChipId,
                                                                                 uint64_t logicalWriteWrCount)
{
    const uint64_t sequence = affinitySrcChipIdSequence_.fetch_add(1, std::memory_order_relaxed);
    const uint8_t candidate =
        static_cast<uint8_t>(URMA_AFFINITY_SRC_CHIP_MIN + sequence % URMA_AFFINITY_SRC_CHIP_COUNT);
    return BuildSrcChipSelectionDecisionWithCandidate(transmittedChipId, logicalWriteWrCount, candidate);
}

UrmaManager::SrcChipSelectionDecision UrmaManager::BuildSrcChipSelectionDecisionWithCandidate(
    uint8_t transmittedChipId, uint64_t logicalWriteWrCount, uint8_t candidateChipId)
{
    const uint32_t srcChipPolicy = RuntimeConfig().ub_numa_src_chip_policy;
    const uint32_t threshold = ubNumaInflightWrDiffThreshold_;
    SrcChipSelectionDecision decision{ candidateChipId, candidateChipId, srcChipPolicy, threshold,
                                       std::max<uint64_t>(logicalWriteWrCount, 1) };
    if (threshold == 0) {
        return decision;
    }
    decision.chip1Inflight =
        std::max(srcChipInflightWrCounts_[URMA_AFFINITY_SRC_CHIP_MIN].value.load(std::memory_order_relaxed), 0);
    decision.chip2Inflight =
        std::max(srcChipInflightWrCounts_[URMA_AFFINITY_SRC_CHIP_MAX].value.load(std::memory_order_relaxed), 0);
    decision.selected = decision.candidate;
    ApplySrcChipDepthFeedback(transmittedChipId, decision);
    return decision;
}

void UrmaManager::ApplySrcChipDepthFeedback(uint8_t transmittedChipId, SrcChipSelectionDecision &decision)
{
    decision.difference = decision.chip1Inflight >= decision.chip2Inflight
                              ? static_cast<uint64_t>(decision.chip1Inflight - decision.chip2Inflight)
                              : static_cast<uint64_t>(decision.chip2Inflight - decision.chip1Inflight);
    if (decision.difference > decision.threshold) {
        decision.selected =
            decision.chip1Inflight < decision.chip2Inflight ? URMA_AFFINITY_SRC_CHIP_MIN : URMA_AFFINITY_SRC_CHIP_MAX;
        decision.depthOverride = decision.selected != decision.candidate;
        return;
    }
    if (decision.policy != static_cast<uint32_t>(UbNumaSrcChipPolicy::ROUND_ROBIN_WITH_AFFINITY)
        || transmittedChipId < URMA_AFFINITY_SRC_CHIP_MIN || transmittedChipId > URMA_AFFINITY_SRC_CHIP_MAX
        || transmittedChipId == decision.candidate) {
        return;
    }
    const uint64_t affinityInflight = transmittedChipId == URMA_AFFINITY_SRC_CHIP_MIN
                                          ? static_cast<uint64_t>(decision.chip1Inflight)
                                          : static_cast<uint64_t>(decision.chip2Inflight);
    const uint64_t candidateInflight = decision.candidate == URMA_AFFINITY_SRC_CHIP_MIN
                                           ? static_cast<uint64_t>(decision.chip1Inflight)
                                           : static_cast<uint64_t>(decision.chip2Inflight);
    if (affinityInflight <= candidateInflight && decision.estimatedWrCount <= candidateInflight - affinityInflight) {
        decision.selected = transmittedChipId;
        decision.affinityOverride = true;
    }
}

bool UrmaManager::ShouldLogSrcChipSelection(const SrcChipSelectionDecision &decision)
{
    return decision.depthOverride;
}

void UrmaManager::ObserveSrcChipSelection(const SrcChipSelectionDecision &decision)
{
    if (ShouldLogSrcChipSelection(decision)) {
        LOG(INFO) << "[URMA_SRC_CHIP_BALANCE] override policy candidate " << static_cast<uint32_t>(decision.candidate)
            << " with chip " << static_cast<uint32_t>(decision.selected) << ", policy=" << decision.policy
            << ", chip1Inflight=" << decision.chip1Inflight << ", chip2Inflight=" << decision.chip2Inflight
            << ", difference=" << decision.difference << ", threshold=" << decision.threshold;
        return;
    }
}

uint8_t UrmaManager::FinalizeSrcChipSelection(const SrcChipSelectionDecision &decision)
{
    ObserveSrcChipSelection(decision);
    return decision.selected;
}

uint8_t UrmaManager::GetAffinitySrcChipId(uint8_t transmittedChipId, bool useNumaAffinity, uint64_t logicalWriteWrCount,
                                          uint8_t *candidateChipId)
{
    if (!useNumaAffinity || RuntimeConfig().ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::DISABLED)) {
        return transmittedChipId;
    }
    const auto decision = BuildSrcChipSelectionDecision(transmittedChipId, logicalWriteWrCount);
    if (candidateChipId != nullptr) {
        *candidateChipId = decision.candidate;
    }
    return FinalizeSrcChipSelection(decision);
}

uint8_t UrmaManager::GetAffinitySrcChipIdForPost(uint8_t transmittedChipId, bool useNumaAffinity, bool firstPost,
                                                 uint8_t logicalWriteChipId, uint64_t logicalWriteWrCount,
                                                 uint8_t *candidateChipId)
{
    if (!useNumaAffinity || RuntimeConfig().ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::DISABLED)) {
        if (candidateChipId != nullptr) {
            *candidateChipId = transmittedChipId;
        }
        return transmittedChipId;
    }
    if (RuntimeConfig().ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::PER_POST) || firstPost) {
        const uint64_t selectionWrCount =
            RuntimeConfig().ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::PER_POST) ? 1 : logicalWriteWrCount;
        return GetAffinitySrcChipId(transmittedChipId, true, selectionWrCount, candidateChipId);
    }
    return logicalWriteChipId;
}

uint8_t UrmaManager::GetAffinitySrcChipIdWithCandidate(uint8_t transmittedChipId, bool useNumaAffinity,
                                                       uint64_t logicalWriteWrCount, uint8_t candidateChipId)
{
    if (!useNumaAffinity || RuntimeConfig().ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::DISABLED)) {
        return transmittedChipId;
    }
    const auto decision =
        BuildSrcChipSelectionDecisionWithCandidate(transmittedChipId, logicalWriteWrCount, candidateChipId);
    return FinalizeSrcChipSelection(decision);
}

UrmaManager::UrmaNumaPostConfig UrmaManager::ResolveNumaPostConfig(uint8_t transmittedSrcChipId, uint8_t dstChipId,
                                                                   bool firstPost, uint8_t logicalWriteChipId,
                                                                   uint64_t logicalWriteWrCount,
                                                                   uint8_t candidateChipId)
{
    bool enabled = (IsUbNumaAffinityConfigured() && IsRegisterWholeArenaEnabled()) && transmittedSrcChipId != INVALID_CHIP_ID
                   && dstChipId != INVALID_CHIP_ID;
    uint8_t resolvedCandidateChipId = candidateChipId;
    const bool reuseLogicalWriteCandidate =
        candidateChipId >= URMA_AFFINITY_SRC_CHIP_MIN && candidateChipId <= URMA_AFFINITY_SRC_CHIP_MAX
        && RuntimeConfig().ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::PER_LOGICAL_WRITE);
    const auto srcChipId =
        reuseLogicalWriteCandidate
            ? GetAffinitySrcChipIdWithCandidate(transmittedSrcChipId, enabled, logicalWriteWrCount, candidateChipId)
            : GetAffinitySrcChipIdForPost(transmittedSrcChipId, enabled, firstPost, logicalWriteChipId,
                                          logicalWriteWrCount, &resolvedCandidateChipId);
    return { enabled, srcChipId, resolvedCandidateChipId, GetSrcChipInflightWrCounter(srcChipId) };
}

void UrmaManager::LogUrmaWaitToFinishElapsed(uint64_t requestId, const std::shared_ptr<UrmaEvent> &event,
                                             uint64_t totalElapsedUs, double totalElapsedMs, double waitElapsedMs,
                                             uint64_t wakeSchedLatencyUs, uint64_t completionObservationLatencyUs,
                                             uint64_t eventProcessingAndWaitLatencyUs, const Status &waitRc,
                                             bool isWaitTimeout) const
{
    UrmaWriteTrace trace;
    if (!isWaitTimeout) {
        trace = event->GetWriteTrace();
    } else {
        trace.postUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.waitUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.pollBeginUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.sleepStartUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.sleepEndUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.pollEndUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.notifyUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.awakeUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.observedUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.writeChunkIndex = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.writeChunkCount = URMA_TIMEOUT_LOG_INVALID_U64;
    }
    const auto sendChipId = event->GetSendChipId();
    const auto dstChipId = event->GetDstChipId();
    const auto portChipId =
        isWaitTimeout ? URMA_TIMEOUT_LOG_INVALID_PORT_CHIP_ID : event->GetLocalPortChipId();
    const auto portId = isWaitTimeout ? URMA_TIMEOUT_LOG_INVALID_PORT_ID : event->GetLocalPortId();
    const ChipPath chipPath{ sendChipId, portChipId, dstChipId };
    SLOW_LOG_IF_OR_VLOG(
        INFO, isWaitTimeout,
        1,
        "[URMA_ELAPSED_TOTAL] [urma_request_id:"
            << requestId << "] urma post to completion cost: " << totalElapsedMs
            << "ms, condition_wait: " << waitElapsedMs
            << "ms, src:" << localUrmaInfo_.localAddress.ToString()
            << ", dst:" << event->GetRemoteAddress() << ", data_size:" << event->GetDataSize()
            << ", write_chunk_idx:" << trace.writeChunkIndex << ", write_chunk_cnt:" << trace.writeChunkCount
            << ", cpu_id:" << sched_getcpu() << ", status: " << waitRc.ToString()
            << ", cqe_status:"
            << (isWaitTimeout ? URMA_TIMEOUT_LOG_INVALID_CQE_STATUS : event->GetStatusCode())
            << ", inflight_wr_cnt: " << tbbEventMap_.size()
            << ", wake_delay:" << wakeSchedLatencyUs
            << ", observe_delay:" << completionObservationLatencyUs
            << ", chain_delay:" << eventProcessingAndWaitLatencyUs
            << ", chip_inflight:{post:[" << event->GetPostSrcChipInflight()
            << "],cur:[" << GetSrcChipInflightWrCountsString() << "]}"
            << ", port_id:" << portId
            << ", chip_id:" << chipPath
            << ", active_jetty:" << urmaResource_->GetActiveSendJettyCount()
            << ", trace_us:{post:" << trace.postUs << ", wait:" << GetTraceOffsetUs(trace.waitUs, trace.postUs)
            << ", poll_begin:" << GetTraceOffsetUs(trace.pollBeginUs, trace.postUs)
            << ", sleep_start:" << GetTraceOffsetUs(trace.sleepStartUs, trace.postUs)
            << ", sleep_end:" << GetTraceOffsetUs(trace.sleepEndUs, trace.postUs)
            << ", poll_end:" << GetTraceOffsetUs(trace.pollEndUs, trace.postUs)
            << ", notify:" << GetTraceOffsetUs(trace.notifyUs, trace.postUs)
            << ", awake:" << GetTraceOffsetUs(trace.awakeUs, trace.postUs)
            << ", observed:" << GetTraceOffsetUs(trace.observedUs, trace.postUs)
            << ", waited:" << trace.waitedForNotification << ", pre_ready:" << trace.preCompletedBeforeWait
            << ", prior_wake:" << trace.wokenByPreviousEvent << ", chain_valid:"
            << trace.eventProcessingAndWaitLatencyValid << "}");
}

Status UrmaManager::CreateUrmaWaitTimeoutStatus(uint64_t requestId, const std::shared_ptr<UrmaEvent> &event,
                                                double elapsedMs, const std::string &reason) const
{
    const auto srcAddress = localUrmaInfo_.localAddress.ToString();
    const auto message = FormatString(
        "[URMA_WAIT_TIMEOUT] [urma_request_id:%zu] timedout waiting, elapsedMs=%f, srcAddress=%s, "
        "targetAddress=%s, remoteInstanceId=%s, dataSize=%zu, op=%s, reason=%s",
        requestId, elapsedMs, srcAddress.c_str(), event->GetRemoteAddress().c_str(),
        event->GetRemoteInstanceId().c_str(), static_cast<size_t>(event->GetDataSize()),
        UrmaEvent::OperationTypeName(event->GetOperationType()), reason.c_str());
    // Message also propagates inside the returned Status.
    LOG(WARNING) << message;
    return Status(K_URMA_WAIT_TIMEOUT, message);
}

Status UrmaManager::WaitForUrmaEvent(uint64_t requestId, int64_t timeoutMs,
                                     const std::shared_ptr<UrmaEvent> &event, UrmaWriteFailure *failure,
                                     UrmaSequentialWaitContext *waitContext)
{
    auto scheduleTimedOutLane = [this, requestId, &event]() {
        auto laneLease = event->GetLaneLease().lock();
        if (laneLease != nullptr) {
            urmaResource_->ScheduleTimedOutSendLane(laneLease, requestId, event->GetRemoteAddress(),
                                                    event->GetRemoteInstanceId());
        }
    };
    if (timeoutMs < 0) {
        event->MarkWaitTimedOut([this, requestId]() { RegisterRetainedTimeoutEvent(requestId); });
        scheduleTimedOutLane();
        return CreateUrmaWaitTimeoutStatus(requestId, event, 0, "request deadline already expired");
    }
    Timer waitTimer;
    event->SetWriteWaitTimeUs(waitTimer.GetStartTimeStampUs());
    Status waitRc = event->WaitFor(std::chrono::milliseconds(timeoutMs), waitContext,
                                   [this, requestId]() { RegisterRetainedTimeoutEvent(requestId); });
    waitTimer.Stop();
    const auto endWaitTimeUs = waitTimer.GetEndTimeStampUs();
    constexpr double US_TO_MS = 1000.0;
    auto totalElapsedUs = endWaitTimeUs - event->GetCreateTimeUs();
    // UrmaEvent::WaitFor returns K_URMA_WAIT_TIMEOUT; keep K_RPC_DEADLINE_EXCEEDED for older Event paths.
    const bool isUrmaWaitTimeout =
        waitRc.GetCode() == StatusCode::K_URMA_WAIT_TIMEOUT || waitRc.GetCode() == StatusCode::K_RPC_DEADLINE_EXCEEDED;
    uint64_t completionObservationLatencyUs = URMA_TIMEOUT_LOG_INVALID_U64;
    uint64_t urmaElapsedUs = totalElapsedUs;
    if (!isUrmaWaitTimeout) {
        completionObservationLatencyUs = event->GetCompletionObservationLatencyUs();
        urmaElapsedUs = totalElapsedUs >= completionObservationLatencyUs
                            ? totalElapsedUs - completionObservationLatencyUs
                            : 0;
    }
    auto totalElapsedMs = static_cast<double>(urmaElapsedUs) / US_TO_MS;
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::URMA_WAIT_LATENCY)).Observe(totalElapsedUs);
    auto waitElapsedMs = waitTimer.ElapsedMicroSecond() / US_TO_MS;

    if (isUrmaWaitTimeout) {
        LogUrmaWaitToFinishElapsed(requestId, event, totalElapsedUs, totalElapsedMs, waitElapsedMs,
                                   URMA_TIMEOUT_LOG_INVALID_U64, URMA_TIMEOUT_LOG_INVALID_U64,
                                   URMA_TIMEOUT_LOG_INVALID_U64, waitRc, true);
        scheduleTimedOutLane();
        return CreateUrmaWaitTimeoutStatus(requestId, event, totalElapsedMs, waitRc.GetMsg());
    }
    auto wakeSchedLatencyUs = event->GetWakeSchedLatencyUs();
    auto eventProcessingAndWaitLatencyUs = event->GetEventProcessingAndWaitLatencyUs();
    LogUrmaWaitToFinishElapsed(requestId, event, totalElapsedUs, totalElapsedMs, waitElapsedMs, wakeSchedLatencyUs,
                               completionObservationLatencyUs, eventProcessingAndWaitLatencyUs, waitRc, false);
    if (event->IsFailed() && failure != nullptr) {
        const int cqeStatus = event->GetStatusCode();
        if (!failure->cqeStatus.has_value() || cqeStatus == URMA_PORT_UNAVAILABLE_STATUS) {
            failure->cqeStatus = cqeStatus;
        }
    }
    RETURN_IF_NOT_OK(waitRc);

    return Status::OK();
}

Status UrmaManager::WaitToFinish(uint64_t requestId, int64_t timeoutMs, UrmaWriteFailure *failure,
                                 UrmaSequentialWaitContext *waitContext)
{
    std::shared_ptr<UrmaEvent> event;
    RETURN_IF_NOT_OK(GetEvent(requestId, event));

    bool retainTimedOutEvent = false;
    Raii deleteEvent([this, &requestId, &retainTimedOutEvent]() {
        if (!retainTimedOutEvent) {
            DeleteEvent(requestId);
        }
    });
    Status waitRc = WaitForUrmaEvent(requestId, timeoutMs, event, failure, waitContext);
    retainTimedOutEvent = event->IsTimedOutRetained();
    RETURN_IF_NOT_OK(waitRc);
    RETURN_IF_NOT_OK(HandleUrmaEvent(requestId, event));
    return Status::OK();
}

Status UrmaManager::HandleUrmaEvent(uint64_t requestId, const std::shared_ptr<UrmaEvent> &event)
{
    RETURN_OK_IF_TRUE(!event->IsFailed());

    const auto statusCode = event->GetStatusCode();
    auto errMsg = FormatString(
        "Polling failed with an error, urma_request_id:%zu, localAddress=%s, remoteAddress=%s, "
        "remoteInstanceId=%s, op=%s, dataSize=%zu, cqeStatus=%d",
        requestId, localUrmaInfo_.localAddress.ToString(),
        event->GetRemoteAddress().empty() ? "unknown" : event->GetRemoteAddress().c_str(),
        event->GetRemoteInstanceId(), UrmaEvent::OperationTypeName(event->GetOperationType()),
        static_cast<size_t>(event->GetDataSize()), statusCode);

    Status rc(K_URMA_ERROR, errMsg);
    LOG(ERROR) << "[URMA_COMPLETION_FAILED] " << rc.ToString();
    return rc;
}

Status UrmaManager::AcquireSendLaneFromConnection(const std::shared_ptr<UrmaConnection> &connection,
                                                  std::shared_ptr<UrmaJetty> &jetty, urma_target_jetty_t *&targetJetty)
{
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(connection != nullptr, K_RUNTIME_ERROR, "Urma connection is null");
    connection->lastActiveMs_.store(static_cast<uint64_t>(GetSteadyClockTimeStampMs()), std::memory_order_relaxed);
    // Bound the per-peer wait by the remaining API deadline so stuck Jettys cannot block callers indefinitely.
    const int64_t remainingUs = RemainingTimeUs();
    RETURN_IF_NOT_OK(connection->AcquireInflightSlot(remainingUs));
    const auto acquireJettyStartUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
    auto rc = urmaResource_->AcquireJetty(jetty);
    const auto acquireJettyUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs()) - acquireJettyStartUs;
    SLOW_LOG_IF_OR_VLOG(
        INFO, acquireJettyUs >= RuntimeConfig().urma_log_threshold_us, 1,
        "[URMA_SEND_LANE_PHASE] phase=acquireJetty, costUs="
            << acquireJettyUs << ", target=" << connection->GetUrmaJfrInfo().localAddress.ToString()
            << ", remoteInstanceId=" << connection->GetUrmaJfrInfo().uniqueInstanceId
            << ", status=" << rc.ToString());
    if (rc.IsError()) {
        connection->OnTransferFinished(false);
        connection->ReleaseInflightSlot();
        if (rc.GetCode() == K_URMA_TRY_AGAIN) {

            const auto stats = urmaResource_->GetSendJettyPoolStats();
            const auto &jfrInfo = connection->GetUrmaJfrInfo();
            const auto srcAddress = localUrmaInfo_.localAddress.ToString();
            const auto targetAddress = jfrInfo.localAddress.ToString();
            const Status backpressure(
                K_URMA_TRY_AGAIN,
                FormatString("URMA send Jetty lane pool exhausted, poolSize=%zu, idleCount=%zu, inUseCount=%zu, "
                             "srcAddress=%s, targetAddress=%s, remoteInstanceId=%s, cause=%s",
                             stats.poolSize, stats.idleCount, stats.inUseCount, srcAddress.c_str(),
                             targetAddress.c_str(), jfrInfo.uniqueInstanceId.c_str(), rc.ToString().c_str()));
            LOG_EVERY_N(ERROR, K_URMA_POOL_EXHAUSTED_LOG_EVERY_N) << backpressure.ToString();
            return backpressure;
        }
        return rc;
    }
    jetty->BindConnection(connection);
    targetJetty = connection->GetTargetJetty();
    if (targetJetty == nullptr) {
        urmaResource_->ReleaseJetty(jetty);
        jetty.reset();
        connection->OnTransferFinished(false);
        connection->ReleaseInflightSlot();
        const auto &jfrInfo = connection->GetUrmaJfrInfo();
        const auto srcAddress = localUrmaInfo_.localAddress.ToString();
        const auto targetAddress = jfrInfo.localAddress.ToString();
        RETURN_STATUS_LOG_ERROR(
            K_RUNTIME_ERROR,
            FormatString("Connection has no imported remote target Jetty, srcAddress=%s, targetAddress=%s, "
                         "remoteInstanceId=%s",
                         srcAddress.c_str(), targetAddress.c_str(), jfrInfo.uniqueInstanceId.c_str()));
    }
    return Status::OK();
}

Status UrmaManager::TryRecoverFailedJettyFromCompletion(uint64_t requestId, int statusCode, uint32_t jettyId)
{
    const auto policy = GetUrmaErrorHandlePolicy(statusCode);
    if (policy != UrmaErrorHandlePolicy::RECREATE_JETTY) {
        return Status::OK();
    }

    const auto activeRetireRc = urmaResource_->RetireActiveSendLane(jettyId);
    if (activeRetireRc.IsOk()) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_RECREATE_JETTY] [urma_request_id:" << requestId
            << "] Retired active lane from completion, jettyId=" << jettyId << ", cqeStatus=" << statusCode;
        return Status::OK();
    }
    // The shared JFC can report a Jetty that is not represented by the active send-lane registry,
    // or another fault path may already have removed its lane. Preserve the registry lookup so
    // retirement remains compatible and idempotent for those completions.
    std::shared_ptr<UrmaJetty> failedJetty;
    auto lookupRc = urmaResource_->GetJettyById(jettyId, failedJetty);
    if (lookupRc.IsError() || failedJetty == nullptr) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_RECREATE_JETTY_SKIP] [urma_request_id:" << requestId << "] Completion Jetty " << jettyId
            << " is not found, cqeStatus=" << statusCode << ", rc=" << lookupRc.ToString();
        return Status::OK();
    }

    LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
        << "[URMA_RECREATE_JETTY] [urma_request_id:" << requestId << "] Trigger from completion, jettyId=" << jettyId
        << ", cqeStatus=" << statusCode;
    return urmaResource_->RetireJetty(failedJetty);
}

Status UrmaManager::CheckCompletionRecordStatus(urma_cr_t completeRecords[], int count,
                                                std::unordered_set<uint64_t> &successCompletedReqs,
                                                std::unordered_map<uint64_t, int> &failedCompletedReqs)
{
    for (int i = 0; i < count; i++) {
        const auto crStatus = completeRecords[i].status;
        const auto userCtx = completeRecords[i].user_ctx;
        const auto jettyId = completeRecords[i].local_id;
        // FLUSH_ERR_DONE is a Jetty-lifecycle event. Its user_ctx is a fake value, so only
        // local_id may be used to advance the already-published pending-delete record.
        if (crStatus == URMA_CR_WR_FLUSH_ERR_DONE) {
            LOG(INFO) << "[URMA_POLL_JFC] Write flush error done for jetty id: " << jettyId;
            LOG_IF_ERROR(urmaResource_->HandleFlushErrDone(jettyId),
                         FormatString("[URMA_FLUSH_JETTY_FAILED] jettyId=%u", jettyId));
            continue;
        }
#ifdef BONDP_HAS_DATAPATH_QUERY
        const auto localPort = ds_bondp_get_cr_local_port_id(&completeRecords[i]);
        const auto portId = localPort.bs.port_idx;
        const auto portChipId = localPort.bs.chip_id;
#else
        const auto portId = UINT8_MAX;
        const auto portChipId = URMA_TIMEOUT_LOG_INVALID_PORT_CHIP_ID;
#endif
        std::shared_ptr<UrmaEvent> event;
        if (GetEvent(userCtx, event).IsOk()) {
            event->SetLocalPortId(portId);
            event->SetLocalPortChipId(portChipId);
        } else {
            LOG(INFO) << "[UrmaEventHandler] [urma_request_id:" << userCtx
                      << "] Event is missing, dropping request, port_id=" << portId;
        }

        // Settle transport ownership by Jetty identity and request generation before notifying
        // the business request. This prevents an old CQE from consuming a reused lane's WR count.
        if (crStatus == URMA_CR_SUCCESS
            || GetUrmaErrorHandlePolicy(crStatus) != UrmaErrorHandlePolicy::RECREATE_JETTY) {
            LOG_IF_ERROR(urmaResource_->CompleteActiveSendLane(jettyId, userCtx, crStatus),
                         FormatString("[URMA_SEND_LANE_COMPLETE_FAILED] jettyId=%u", jettyId));
        } else {
            uint64_t requestIdFloor = 0;
            if (urmaResource_->IsStaleSendCompletion(jettyId, userCtx, requestIdFloor)) {
                LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
                    << "[URMA_STALE_FATAL_CQE] [urma_request_id:" << userCtx
                    << "] A stale fatal CQE still invalidates the physical Jetty, jettyId=" << jettyId
                    << ", floor_urma_request_id=" << requestIdFloor << ", cqeStatus=" << crStatus;
            }
            LOG_IF_ERROR(TryRecoverFailedJettyFromCompletion(userCtx, crStatus, jettyId),
                         FormatString("[URMA_RECREATE_JETTY_FAILED] [urma_request_id:%zu] jettyId=%u, cqeStatus=%d",
                                      userCtx, jettyId, crStatus));
        }

        // Classify the business result by request identity for CheckAndNotify().
        if (crStatus == URMA_CR_SUCCESS) {
            VLOG(1) << "[URMA_POLL_JFC] [urma_request_id:" << userCtx << "] Got event";
            successCompletedReqs.insert(userCtx);
        } else {
            LOG_EVERY_N(ERROR, FAILURE_LOG_RATE) << FormatString(
                "[URMA_POLL_JFC]: [urma_request_id:%zu] urma_poll_jfc return failed completion record, "
                "CR.status: %d, port_id: %u",
                userCtx, crStatus, portId);
            failedCompletedReqs[userCtx] = crStatus;
        }
    }

    if (!failedCompletedReqs.empty()) {
        RETURN_STATUS(K_URMA_ERROR,
                      FormatString("[URMA_POLL_JFC]: urma_poll_jfc return failed completion record, failed_count:%zu, "
                                   "suggest: %s",
                                   failedCompletedReqs.size(), URMA_ERROR_SUGGEST));
    }
    return Status::OK();
}

Status UrmaManager::DrainJfcCompletions(urma_jfc_t *jfc, std::unordered_set<uint64_t> &successCompletedReqs,
    std::unordered_map<uint64_t, int> &failedCompletedReqs, UrmaWriteTrace &pollTrace)
{
    Status pollStatus = Status::OK();
    std::array<urma_cr_t, URMA_COMPLETION_POLL_BATCH_SIZE> records{};
    int completionCount = 0;
    do {
        Timer pollTimer;
        completionCount = ds_urma_poll_jfc(jfc, URMA_COMPLETION_POLL_BATCH_SIZE, records.data());
        pollTimer.Stop();
        CHECK_FAIL_RETURN_STATUS(completionCount >= 0
                                     && static_cast<uint32_t>(completionCount) <= URMA_COMPLETION_POLL_BATCH_SIZE,
                                 K_URMA_ERROR, "Failed to poll URMA event completions");
        if (completionCount > 0) {
            pollTrace.pollBeginUs = pollTimer.GetStartTimeStampUs();
            pollTrace.pollEndUs = pollTimer.GetEndTimeStampUs();
            auto status = CheckCompletionRecordStatus(records.data(), completionCount, successCompletedReqs,
                                                      failedCompletedReqs);
            if (status.IsError() && pollStatus.IsOk()) {
                pollStatus = status;
            }
        }
    } while (completionCount > 0);
    return pollStatus;
}

Status UrmaManager::PollJfcEvent(urma_jfc_t *jfc, std::unordered_set<uint64_t> &successCompletedReqs,
    std::unordered_map<uint64_t, int> &failedCompletedReqs, UrmaWriteTrace &pollTrace)
{
    CHECK_FAIL_RETURN_STATUS(jfc != nullptr, K_URMA_ERROR, "URMA JFC is null");
    constexpr int maxEvents = 1;
    constexpr int eventWaitTimeoutMs = 100;
    std::array<urma_jfc_t *, maxEvents> eventJfcs{};
    Timer waitTimer;
    const int eventCount = ds_urma_wait_jfc(urmaResource_->GetJfce(), maxEvents, eventWaitTimeoutMs, eventJfcs.data());
    waitTimer.Stop();
    pollTrace.sleepStartUs = waitTimer.GetStartTimeStampUs();
    pollTrace.sleepEndUs = waitTimer.GetEndTimeStampUs();
    CHECK_FAIL_RETURN_STATUS(eventCount >= 0 && eventCount <= maxEvents, K_URMA_ERROR,
                             "Failed to wait for URMA completion notification");
    if (eventCount == 0) {
        return Status::OK();
    }
    urma_jfc_t *eventJfc = eventJfcs[0];
    Status pollStatus = Status::OK();
    {
        // A notification must be acknowledged even when shutdown or a poll error exits this scope.
        Raii ackGuard([&eventJfc]() {
            if (eventJfc != nullptr) {
                uint32_t ackCount = 1;
                ds_urma_ack_jfc(&eventJfc, &ackCount, 1);
            }
        });
        CHECK_FAIL_RETURN_STATUS(eventJfc != nullptr && eventJfc == jfc, K_URMA_ERROR,
                                 "URMA completion notification returned a null or unexpected JFC");
        if (serverStop_.load()) {
            return Status::OK();
        }
        pollStatus = DrainJfcCompletions(eventJfc, successCompletedReqs, failedCompletedReqs, pollTrace);
    }

    const auto rearmStatus = ds_urma_rearm_jfc(eventJfc, false);
    if (rearmStatus != URMA_SUCCESS) {
        LOG_EVERY_N(ERROR, K_URMA_ERROR_LOG_EVERY_N)
            << "Failed to rearm URMA completion notifications, ret=" << rearmStatus;
        if (pollStatus.IsOk()) {
            pollStatus = Status(K_URMA_ERROR, "Failed to rearm URMA completion notifications");
        }
    }
    return pollStatus;
}

Status UrmaManager::PollJfcWait(urma_jfc_t *urmaJfc, const uint64_t maxTryCount,
                                std::unordered_set<uint64_t> &successCompletedReqs,
                                std::unordered_map<uint64_t, int> &failedCompletedReqs, UrmaWriteTrace &pollTrace)
{
    if (urmaResource_->IsEventModeEnabled()) {
        return PollJfcEvent(urmaJfc, successCompletedReqs, failedCompletedReqs, pollTrace);
    }
    std::array<urma_cr_t, URMA_COMPLETION_POLL_BATCH_SIZE> completeRecords;
    int cnt;

    const uint32_t logThresholdUs = RuntimeConfig().urma_log_threshold_us;
    // trys maxTryCount times to get an event
    for (uint64_t i = 0; i < maxTryCount; ++i) {
        const auto pollStartUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
        const auto pollGapAfterLastEndUs = pollLastEndUs_ == 0 ? 0 : pollStartUs - pollLastEndUs_;
        const auto pollStartIntervalUs = pollLastStartUs_ == 0 ? 0 : pollStartUs - pollLastStartUs_;
        if (pollGapAfterLastEndUs > logThresholdUs || pollStartIntervalUs > logThresholdUs) {
            LOG(INFO) << "[URMA_ELAPSED_THREAD_SHED]: urma_poll_jfc loop gap, lastPollEndToThisPollStart "
                      << pollGapAfterLastEndUs << "us, lastPollStartToThisPollStart " << pollStartIntervalUs
                      << "us, cpuid: " << sched_getcpu() << ", suggest: " << URMA_ELAPSED_THREAD_SCHED_SUGGEST;
        }
        Timer timer;
        cnt = ds_urma_poll_jfc(urmaJfc, URMA_COMPLETION_POLL_BATCH_SIZE, completeRecords.data());
        timer.Stop();
        auto pollElapsedUs = timer.ElapsedMicroSecond();
        pollLastStartUs_ = pollStartUs;
        pollLastEndUs_ = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
        LOG_IF(INFO, pollElapsedUs > logThresholdUs)
            << "[URMA_ELAPSED_POLL_JFC]: urma_poll_jfc cost " << pollElapsedUs << "us, cpuid: " << sched_getcpu()
            << ", suggest: " << URMA_ELAPSED_POLL_JFC_SUGGEST;
        if (cnt == 0) {
            // If there is nothing to poll, just sleep.
            // Note that it takes on average 50us to wake up with usleep(0), due to OS timerslack settings.
            Timer sleepTimer;
            const struct timespec ts{ 0, 1000 };
            nanosleep(&ts, nullptr);
            sleepTimer.Stop();
            auto sleepElapsedUs = sleepTimer.ElapsedMicroSecond();
            // Preserve this across PollJfcWait invocations so a completion
            // observed by a later invocation still reports the latest sleep.
            pollTrace.sleepStartUs = sleepTimer.GetStartTimeStampUs();
            pollTrace.sleepEndUs = sleepTimer.GetEndTimeStampUs();
            LOG_IF(INFO, sleepElapsedUs > logThresholdUs)
                << "[URMA_ELAPSED_THREAD_SHED]: urma_poll_jfc thread wake up after nanosleep(1us) cost "
                << sleepElapsedUs << "us, cpuid: " << sched_getcpu()
                << ", suggest: " << URMA_ELAPSED_THREAD_SCHED_SUGGEST;
        } else if (cnt < 0) {
            RETURN_STATUS_LOG_ERROR(K_URMA_ERROR,
                                    FormatString("[URMA_POLL_JFC]: call urma_poll_jfc failed, ret:%d, suggest: %s", cnt,
                                                 URMA_ERROR_SUGGEST));
        } else if (cnt > 0) {
            pollTrace.pollBeginUs = timer.GetStartTimeStampUs();
            pollTrace.pollEndUs = timer.GetEndTimeStampUs();
            return CheckCompletionRecordStatus(completeRecords.data(), cnt, successCompletedReqs,
                                               failedCompletedReqs);
        }
        if (serverStop_.load()) {
            LOG(INFO) << "Worker exiting.";
            return Status::OK();
        }
    }
    RETURN_STATUS(K_TRY_AGAIN, FormatString("No Event present in JFC"));
}

Status UrmaManager::ImportRemoteJettyLocked(const UrmaJfrInfo &jfrInfo, const UrmaHandshakeReqPb &request,
                                           uint32_t &localJettyId)
{
    LOG(INFO) << "Begin to import remote jfr.";

    const std::string remoteConnectionId =
        jfrInfo.clientId.empty() ? jfrInfo.localAddress.ToString() : jfrInfo.clientId;
    // Insert or update the connection (in case the sending worker restarts)
    std::shared_ptr<UrmaConnection> previous;
    TbbUrmaConnectionMap::accessor accessor;
    auto res = urmaConnectionMap_.insert(accessor, remoteConnectionId);
    if (!res && accessor->second != nullptr) {
        if (accessor->second->GetUrmaJfrInfo().ToString() == jfrInfo.ToString()
            && !accessor->second->IsCircuitBroken()) {
            // Identical connection already exists, return existing local Jetty ID
            RETURN_IF_NOT_OK(GetOrCreateLocalJetty(remoteConnectionId, localJettyId, JettyType::RECV));
            auto rc = ImportOutboundSegments(request, *accessor->second);
            if (rc.IsError()) accessor->second->RequireReconnect();
            return rc;
        }
        previous = accessor->second;
        if (previous->GetUrmaJfrInfo().uniqueInstanceId == jfrInfo.uniqueInstanceId) {
            CHECK_FAIL_RETURN_STATUS(previous->CanReconnect(), K_URMA_TRY_AGAIN,
                                     "Peer circuit-broken; reconnect cooldown has not elapsed");
        }
    }
    bool success = false;
    Raii raii([&success, &accessor, &previous, res, this]() {
        if (!success && previous != nullptr) {
            previous->RequireReconnect();
        }
        if (!success && res) {
            LOG(INFO) << "Fail to import remote jfr.";
            urmaConnectionMap_.erase(accessor);
        }
    });

    // Import the remote JFR as a target Jetty (no local Jetty needed at import time).
    std::unique_ptr<UrmaTargetJetty> targetJetty;
    RETURN_IF_NOT_OK(ImportTargetJetty(jfrInfo, targetJetty, nullptr));

    // Get or create a local JETTY for this connection (reused across reconnections)
    RETURN_IF_NOT_OK(GetOrCreateLocalJetty(remoteConnectionId, localJettyId, JettyType::RECV));

    auto connection = std::make_shared<UrmaConnection>(std::move(targetJetty), jfrInfo);
    if (previous != nullptr) {
        RETURN_IF_NOT_OK(connection->PrepareReplacement(*previous));
    }
    RETURN_IF_NOT_OK(ImportOutboundSegments(request, *connection));
    accessor->second = std::move(connection);
    success = true;
    return Status::OK();
}

Status UrmaManager::ImportTargetJetty(const UrmaJfrInfo &remoteInfo, std::unique_ptr<UrmaTargetJetty> &targetJetty,
                                      urma_jetty_t *localJetty)
{
    LOG(INFO) << "Begin to import target jft.";
    Timer timer;

    if (!remoteInfo.rjettyBuf.empty()) {
        if (remoteInfo.rjettyBuf.size() < sizeof(urma_rjetty_t)) {
            RETURN_STATUS(K_RUNTIME_ERROR,
                          FormatString("Invalid delegated rjetty length=%zu", remoteInfo.rjettyBuf.size()));
        }
        // Make a local mutable copy of the delegated blob. The UMDK import API takes a
        // non-const urma_rjetty_t*, and we must not modify the caller's const object.
        std::string localRjettyBuf = remoteInfo.rjettyBuf;
        auto *rjetty = reinterpret_cast<urma_rjetty_t *>(localRjettyBuf.data());
        rjetty->tp_type = URMA_CTP;
        LOG(INFO) << "[URMA_CONNECT] Import target jetty using delegated context, length=" << localRjettyBuf.size();
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
            UrmaTargetJetty::Import(urmaResource_->GetContext(), rjetty, urmaResource_->GetUrmaToken(), targetJetty),
            FormatString("Failed to import target jetty, remoteInfo: %s", remoteInfo.ToString()));
    } else {
        bondp_rjetty_t bondpRemoteJetty{};
        urma_rjetty_t remoteJetty{};
        RETURN_IF_NOT_OK(BuildRemoteJetty(remoteInfo, remoteJetty));
        bondpRemoteJetty.base = remoteJetty;
        bondpRemoteJetty.jetty = localJetty;
        bondpRemoteJetty.base.flag.bs.has_drv_ext = 1;
        LOG(INFO) << "[URMA_CONNECT] Import target jetty using legacy handshake";
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
            UrmaTargetJetty::Import(urmaResource_->GetContext(), &(bondpRemoteJetty.base),
                                    urmaResource_->GetUrmaToken(), targetJetty),
            FormatString("Failed to import target jetty, remoteInfo: %s", remoteInfo.ToString()));
    }
    LOG_IF(INFO, timer.ElapsedMilliSecond() > 1)
        << "[URMA_CONNECT] Import target jetty elapsed = " << timer.ElapsedMilliSecond() << "ms"
        << ", cpuid: " << sched_getcpu() << ", remoteInfo: " << remoteInfo.ToString();
    return Status::OK();
}

Status UrmaManager::ImportOutboundSegments(const UrmaHandshakeReqPb &handShake, UrmaConnection &connection)
{
    for (int i = 0; i < handShake.seg_infos_size(); i++) {
        const auto &segInfo = handShake.seg_infos(i);
        RETURN_IF_NOT_OK_APPEND_MSG(
            connection.ImportRemoteSeg(segInfo, urmaResource_->GetContext(), urmaResource_->GetUrmaToken(),
                                       importSegmentFlag_),
            "Failed to import remote segment in FinalizeOutboundConnection");
    }

    return Status::OK();
}

Status UrmaManager::InitializeOutboundConnection(const UrmaHandshakeReqPb &handShake,
    const UrmaJfrInfo &remoteInfo, std::shared_ptr<UrmaConnection> &connection)
{
    std::unique_ptr<UrmaTargetJetty> targetJetty;
    RETURN_IF_NOT_OK(ImportTargetJetty(remoteInfo, targetJetty, nullptr));
    connection = std::make_shared<UrmaConnection>(std::move(targetJetty), remoteInfo);
    return ImportOutboundSegments(handShake, *connection);
}

Status UrmaManager::TryReuseOutboundConnection(const UrmaHandshakeReqPb &handShake,
                                                const std::shared_ptr<UrmaConnection> &connection,
                                                const UrmaJfrInfo &remoteInfo, ConnectionOwnership ownership,
                                                std::shared_ptr<UrmaConnection> *clientOwner, bool &reused)
{
    reused = false;
    if (connection == nullptr || connection->GetUrmaJfrInfo().ToString() != remoteInfo.ToString()
        || connection->IsCircuitBroken()) {
        return Status::OK();
    }

    // A matching JFR does not imply that the worker's registered segment set is unchanged.
    auto importStatus = ImportOutboundSegments(handShake, *connection);
    if (importStatus.IsError()) {
        connection->RequireReconnect();
        return importStatus;
    }

    RetainFinalizedConnection(connection, ownership, clientOwner);
    reused = true;
    return Status::OK();
}

Status UrmaManager::FindReusableOutboundConnection(const UrmaHandshakeReqPb &handShake, const std::string &id,
                                                   const UrmaJfrInfo &remoteInfo, ConnectionOwnership ownership,
                                                   std::shared_ptr<UrmaConnection> *clientOwner, bool &reused)
{
    // Healthy reuse needs only shared map access, but still observes the peer circuit breaker.
    TbbUrmaConnectionMap::const_accessor existing;
    reused = false;
    if (!urmaConnectionMap_.find(existing, id)) {
        return Status::OK();
    }
    return TryReuseOutboundConnection(handShake, existing->second, remoteInfo, ownership, clientOwner, reused);
}

void UrmaManager::RetainClientConnection(const std::shared_ptr<UrmaConnection> &connection,
                                         std::shared_ptr<UrmaConnection> &clientOwner)
{
    connection->clientOwners_.fetch_add(1, std::memory_order_relaxed);
    clientOwner = connection;
}

void UrmaManager::MarkWorkerConnectionOwned(const std::shared_ptr<UrmaConnection> &connection)
{
    connection->workerOwned_.store(true, std::memory_order_relaxed);
}

void UrmaManager::RetainFinalizedConnection(const std::shared_ptr<UrmaConnection> &connection,
                                            ConnectionOwnership ownership, std::shared_ptr<UrmaConnection> *clientOwner)
{
    if (ownership == ConnectionOwnership::CLIENT_REF) {
        RetainClientConnection(connection, *clientOwner);
    } else {
        MarkWorkerConnectionOwned(connection);
    }
}

Status UrmaManager::ValidateConnectionOwnership(ConnectionOwnership ownership,
                                                const std::shared_ptr<UrmaConnection> *clientOwner)
{
    CHECK_FAIL_RETURN_STATUS(ownership != ConnectionOwnership::CLIENT_REF || clientOwner != nullptr, K_INVALID,
                             "Client connection ownership requires an output owner");
    CHECK_FAIL_RETURN_STATUS(ownership != ConnectionOwnership::WORKER_OWNED || clientOwner == nullptr, K_INVALID,
                             "Worker connection ownership does not accept a client owner");
    return Status::OK();
}

Status UrmaManager::FinalizeOutboundConnection(const UrmaHandshakeRspPb &rsp, ConnectionOwnership ownership,
                                               std::shared_ptr<UrmaConnection> *clientOwner)
{
    RETURN_IF_NOT_OK(ValidateConnectionOwnership(ownership, clientOwner));
    CHECK_FAIL_RETURN_STATUS(rsp.has_hand_shake(), K_INVALID, "UrmaHandshakeRspPb has no hand_shake");

    const auto &handShake = rsp.hand_shake();
    UrmaJfrInfo remoteInfo;
    RETURN_IF_NOT_OK(remoteInfo.FromProto(handShake));
    LOG(INFO) << "Start import remote jetty, remote urma info: " << remoteInfo.ToString()
              << ", local address:" << localUrmaInfo_.localAddress;

    const HostPort requestAddress(handShake.address().host(), handShake.address().port());
    const std::string remoteConnectionId = requestAddress.ToString();

    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    bool reused = false;
    RETURN_IF_NOT_OK(FindReusableOutboundConnection(handShake, remoteConnectionId, remoteInfo, ownership,
                                                    clientOwner, reused));
    RETURN_OK_IF_TRUE(reused);
    std::shared_ptr<UrmaConnection> previous;
    TbbUrmaConnectionMap::accessor accessor;
    auto res = urmaConnectionMap_.insert(accessor, remoteConnectionId);
    if (!res && accessor->second != nullptr) {
        RETURN_IF_NOT_OK(TryReuseOutboundConnection(handShake, accessor->second, remoteInfo, ownership,
                                                    clientOwner, reused));
        RETURN_OK_IF_TRUE(reused);
        previous = accessor->second;
        if (previous->GetUrmaJfrInfo().uniqueInstanceId == remoteInfo.uniqueInstanceId) {
            CHECK_FAIL_RETURN_STATUS(previous->CanReconnect(), K_URMA_TRY_AGAIN,
                                     "Peer circuit-broken; reconnect cooldown has not elapsed");
        }
    }
    bool success = false;
    Raii raii([&success, &accessor, &previous, res, this]() {
        if (!success && previous != nullptr) {
            previous->RequireReconnect();
        }
        if (!success && res) {
            LOG(INFO) << "Erase outbound connection.";
            urmaConnectionMap_.erase(accessor);
        }
    });

    std::shared_ptr<UrmaConnection> connection;
    RETURN_IF_NOT_OK(InitializeOutboundConnection(handShake, remoteInfo, connection));
    if (previous != nullptr) {
        RETURN_IF_NOT_OK(connection->PrepareReplacement(*previous));
    }
    accessor->second = connection;
    RetainFinalizedConnection(connection, ownership, clientOwner);
    success = true;

    return Status::OK();
}

uint64_t UrmaManager::GenerateReqId()
{
    return requestId_.fetch_add(1) & URMA_EFFECTIVE_REQUEST_ID_MASK;
}

static urma_status_t PostJettyRw(const std::shared_ptr<UrmaJetty> &jetty, urma_opcode_t opcode,
                                 urma_target_jetty_t *targetJetty, urma_target_seg_t *remoteSeg,
                                 urma_target_seg_t *localSeg, uint64_t remoteAddress, uint64_t localAddress,
                                 uint64_t length, urma_jfs_wr_flag_t flag, uint64_t userCtx, bool useNumaAffinity,
                                 uint32_t src_chip_id, uint32_t dst_chip_id)
{
    auto permit = jetty == nullptr ? UrmaJetty::PostPermit{} : jetty->TryAcquirePostPermit();
    if (!permit) {
        // Real UMDK defines URMA_EAGAIN as EAGAIN. Use the errno value directly so the
        // production gate does not require changes to the repository's separate mock ABI.
        return static_cast<urma_status_t>(EAGAIN);
    }
    urma_sge_t localSge{};
    localSge.addr = localAddress;
    localSge.len = static_cast<uint32_t>(length);
    localSge.tseg = localSeg;
    localSge.user_tseg = nullptr;
    urma_sge_t remoteSge{};
    remoteSge.addr = remoteAddress;
    remoteSge.len = static_cast<uint32_t>(length);
    remoteSge.tseg = remoteSeg;
    remoteSge.user_tseg = nullptr;

    urma_sg_t src{};
    urma_sg_t dst{};
    if (opcode == URMA_OPC_READ) {
        src = { .sge = &remoteSge, .num_sge = 1 };
        dst = { .sge = &localSge, .num_sge = 1 };
    } else {
        src = { .sge = &localSge, .num_sge = 1 };
        dst = { .sge = &remoteSge, .num_sge = 1 };
    }

    bondp_jfs_wr_t bondp_wr{};
    urma_jfs_wr_t *base = &bondp_wr.base;
    base->opcode = opcode;
    base->flag = flag;
    base->flag.bs.has_drv_ext = useNumaAffinity ? 1 : 0;
    base->tjetty = targetJetty;
    base->user_ctx = userCtx;
    base->rw = { .src = src, .dst = dst, .target_hint = 0, .notify_data = 0 };
    base->next = nullptr;
    bondp_wr.src_chip_id = src_chip_id;
    bondp_wr.dst_chip_id = dst_chip_id;

    urma_jfs_wr_t *badWr = nullptr;

    return ds_urma_post_jetty_send_wr(permit.Raw(), base, &badWr);
}

Status UrmaManager::UrmaWriteImpl(const UrmaWriteArgs &args, std::vector<uint64_t> &eventKeys,
                                  const std::shared_ptr<UrmaSendLaneLease> &externalLaneLease,
                                  UrmaWriteFailure *failure)
{
    if (args.size == 0) {
        return Status::OK();
    }
    urma_jfs_wr_flag_t flag{};
    flag.bs.complete_enable = 1;
    uint8_t transmittedSrcChipId = args.srcChipId;
    // Type 0 keeps the transmitted chip, type 1 selects on the first post and reuses it for the logical write,
    // and type 2 selects independently for every post. Keep this decision inside GetAffinitySrcChipIdForPost so
    // tests can guard the loop granularity rather than only the underlying candidate policy.
    uint8_t srcChipId = transmittedSrcChipId;

    uint64_t writtenSize = 0;
    uint64_t remainSize = args.size;
    const uint64_t maxWriteSize = std::min<uint64_t>(urmaResource_->GetMaxWriteSize(), UINT32_MAX);
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(maxWriteSize > 0, K_RUNTIME_ERROR, "URMA max write size is zero");
    const uint64_t targetChunkCount = args.size > URMA_WRITE_BALANCE_THRESHOLD_BYTES ? 2 : 1;
    const uint64_t deviceChunkCount = args.size / maxWriteSize + (args.size % maxWriteSize == 0 ? 0 : 1);
    const uint64_t writeChunkCount = std::max(targetChunkCount, deviceChunkCount);
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(writeChunkCount > 0, K_RUNTIME_ERROR, "URMA write chunk count is zero");
    const uint64_t balancedWriteChunkSize =
        args.size / writeChunkCount + (args.size % writeChunkCount == 0 ? 0 : 1);
    uint64_t writeChunkIndex = 0;
    Timer timer;
    std::shared_ptr<UrmaJetty> jetty;
    urma_target_jetty_t *targetJetty = nullptr;
    const bool ownsLaneLease = externalLaneLease == nullptr;
    auto laneLease = externalLaneLease;
    if (ownsLaneLease) {
        RETURN_IF_NOT_OK(AcquireSendLaneFromConnection(args.connection, jetty, targetJetty));
        const auto registerLaneStartUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
        laneLease =
            std::make_shared<UrmaSendLaneLease>(jetty, requestId_.load(std::memory_order_relaxed), args.connection);
        auto registerRc = urmaResource_->RegisterActiveSendLane(laneLease);
        const auto registerLaneUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs()) - registerLaneStartUs;
            SLOW_LOG_IF_OR_VLOG(
            INFO, false, 1,
            "[URMA_SEND_LANE_PHASE] phase=createAndRegisterLane, costUs="
                << registerLaneUs << ", dataSize=" << args.size << ", target=" << args.remoteAddress
                << ", status=" << registerRc.ToString());
        if (registerRc.IsError()) {
            LOG_IF_ERROR(urmaResource_->RetireJetty(jetty),
                         "Failed to retire URMA send Jetty after lane registration failure");
            args.connection->OnTransferFinished(false);
            args.connection->ReleaseInflightSlot();
            return registerRc;
        }
    } else {
        laneLease = externalLaneLease;
        jetty = laneLease->GetJetty();
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(jetty != nullptr, K_RUNTIME_ERROR,
                                             "Batch Get URMA send lane Jetty is null");
        targetJetty = args.connection == nullptr ? nullptr : args.connection->GetTargetJetty();
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(targetJetty != nullptr, K_RUNTIME_ERROR,
                                         "Batch Get write got empty remote target Jetty");
    bool laneLeaseSealed = false;
    auto sealLaneLease = [this, &laneLease, &laneLeaseSealed]() {
        if (laneLeaseSealed) {
            return Status::OK();
        }
        laneLeaseSealed = true;
        // A Batch Get RPC owns an external lease and seals it at RPC scope.
        // Object-level writes must not settle that lease independently.
        return SealSendLaneLease(laneLease);
    };
    Raii sealOnExit([&sealLaneLease, ownsLaneLease]() {
        if (ownsLaneLease) {
            LOG_IF_ERROR(sealLaneLease(), "Failed to seal URMA write lane lease");
        }
    });
    auto cleanupSubmittedEvents = [this, &eventKeys, &sealLaneLease, ownsLaneLease, failure]() {
        if (ownsLaneLease) {
            LOG_IF_ERROR(sealLaneLease(), "Failed to seal URMA write lane lease during cleanup");
        }
        if (eventKeys.empty()) {
            return;
        }
        auto remainingTime = []() { return RemainingTimeMs(); };
        auto errorHandler = [](Status &status) { return status; };
        LOG_IF_ERROR(WaitFastUbTransportEventWithFailure(eventKeys, remainingTime, errorHandler, failure),
                     "Failed to cleanup submitted URMA write events");
        eventKeys.clear();
    };
    while (remainSize > 0) {
        const auto numaConfig = ResolveNumaPostConfig(transmittedSrcChipId, args.dstChipId, writeChunkIndex == 0,
                                                      srcChipId, writeChunkCount);
        srcChipId = numaConfig.srcChipId;
        const bool useNumaAffinity = numaConfig.enabled;
        auto *srcChipInflightCounter = numaConfig.inflightCounter;
        const uint64_t writeSize = std::min(remainSize, balancedWriteChunkSize);
        ++writeChunkIndex;
        const uint64_t key = GenerateReqId();
        const uint64_t remoteAddress = args.remoteDataAddress + writtenSize;
        const uint64_t localAddress = args.localDataAddress + writtenSize;

        std::shared_ptr<UrmaEvent> event;
        auto createRc = CreateEvent(key, args.connection, laneLease, args.remoteAddress, writeSize,
                                    UrmaEvent::OperationType::WRITE, srcChipInflightCounter, args.waiter, &event,
                                    args.lateCompletionContext);
        if (createRc.IsError()) {
            if (ownsLaneLease) {
                LOG_IF_ERROR(urmaResource_->RequestRetireActiveSendLane(laneLease),
                             "Failed to request URMA write lane retirement after event creation failure");
            }
            cleanupSubmittedEvents();
            return createRc;
        }
        event->SetWriteChunkInfo(writeChunkIndex, writeChunkCount);
        event->SetSendChipId(srcChipId);
        event->SetDstChipId(args.dstChipId);
        laneLease->AddWr();
        urma_status_t ret;
        Timer t;
        event->SetWritePostTimeUs(t.GetStartTimeStampUs());

        auto jettyId = jetty->GetJettyId();
        RecordNumaWriteChipCounts(srcChipId, args.dstChipId);
        if (useNumaAffinity && RuntimeConfig().ub_numa_rr_type != static_cast<uint32_t>(UbNumaRrType::DISABLED)) {
            RecordNumaWriteSourceSwitchCount(transmittedSrcChipId, srcChipId);
        }
        LOG_EVERY_N(INFO, K_URMA_WARNING_LOG_EVERY_N)
            << "URMA write useNumaAffinity:" << useNumaAffinity << ", src:" << static_cast<uint32_t>(srcChipId)
            << ", dst:" << static_cast<uint32_t>(args.dstChipId) << ", jetty id:" << jettyId
            << ", urma_inflight_wr_count:" << tbbEventMap_.size()
            << ", numa_write_counts:" << GetNumaWriteChipCountsString();
        if (useNumaAffinity) {
            auto numaInjectRc = []() -> Status {

                return Status::OK();
            }();
            if (numaInjectRc.IsError()) {
                LOG_IF_ERROR(urmaResource_->CancelActiveSendLane(laneLease),
                             "Failed to cancel URMA WR after NUMA-affinity post setup failure");
                if (ownsLaneLease) {
                    LOG_IF_ERROR(urmaResource_->RequestRetireActiveSendLane(laneLease),
                                 "Failed to request URMA lane retirement after NUMA-affinity post setup failure");
                }
                // Event lifetime is independent from the owned/shared lane policy. This key has not been appended to
                // eventKeys, so cleanupSubmittedEvents() cannot remove it.
                DeleteEvent(key);
                cleanupSubmittedEvents();
                return numaInjectRc;
            }
        }
        ret = PostJettyRw(jetty, URMA_OPC_WRITE, targetJetty, args.remoteSeg, args.localSeg, remoteAddress,
                          localAddress, writeSize, flag, key, useNumaAffinity, srcChipId, args.dstChipId);
        if (ret != URMA_SUCCESS) {
            if (failure != nullptr && !failure->providerStatus.has_value()) {
                failure->providerStatus = static_cast<int>(ret);
            }
            LOG_IF_ERROR(urmaResource_->CancelActiveSendLane(laneLease), "Failed to cancel unaccepted URMA write WR");
            DeleteEvent(key);
            cleanupSubmittedEvents();
            const auto srcAddress = localUrmaInfo_.localAddress.ToString();
            const auto remoteInstanceId =
                args.connection == nullptr ? "" : args.connection->GetUrmaJfrInfo().uniqueInstanceId.c_str();
            // Failure storms repeat per WR; the returned Status still reaches every caller, so only
            // the 1st and every 100th occurrence is logged here.
            const std::string writeErrMsg = FormatString(
                "[URMA_WRITE]: [urma_request_id:%zu] call urma_post_jetty_send_wr failed, "
                "ret: %d, srcAddress=%s, targetAddress=%s, remoteInstanceId=%s, "
                "dataSize=%zu, srcChipId=%u, dstChipId=%u, useNumaAffinity=%s, suggest: %s",
                key, ret, srcAddress.c_str(), args.remoteAddress.c_str(), remoteInstanceId,
                static_cast<size_t>(writeSize), static_cast<uint32_t>(srcChipId),
                static_cast<uint32_t>(args.dstChipId), useNumaAffinity ? "true" : "false", URMA_ERROR_SUGGEST);
            LOG_EVERY_N(ERROR, FAILURE_LOG_RATE) << writeErrMsg;
            return Status(K_URMA_ERROR, std::move(writeErrMsg));
        }
        event->SetPostSrcChipInflight(GetSrcChipInflightWrCountsString());
        t.Stop();
        auto elapsedUs = t.ElapsedMicroSecond();
        auto vlogLevel = elapsedUs > URMA_WRITE_VLOG0_LIMIT_US ? 0 : 1;
        VLOG(vlogLevel) << "[UrmaWrite] [urma_request_id:" << key << "] URMA finish write, cpuid:" << sched_getcpu()
                        << ", elapsed:" << elapsedUs << " us, jetty id:" << jettyId;

        remainSize -= writeSize;
        writtenSize += writeSize;
        eventKeys.emplace_back(key);
    }

    return Status::OK();
}

Status UrmaManager::AcquireSendLane(const UrmaRemoteAddrPb &urmaInfo, std::shared_ptr<UrmaSendLaneLease> &laneLease)
{
    laneLease.reset();
    const HostPort requestAddress(urmaInfo.request_address().host(), urmaInfo.request_address().port());
    std::string remoteConnectionId = urmaInfo.client_id().empty() ? requestAddress.ToString() : urmaInfo.client_id();
    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor constAccessor;
    // The comm layer has already exchanged the jfr, and we should be able to locate the entry.
    auto res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    if (!res && !urmaInfo.client_id().empty()) {
        remoteConnectionId = requestAddress.ToString();
        res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(res, K_RUNTIME_ERROR,
                                         FormatString("Failed to find jfr from %s", remoteConnectionId));
    auto connection = constAccessor->second;
    constAccessor.release();
    l.unlock();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(connection != nullptr, K_RUNTIME_ERROR, "Urma connection is null");
    std::shared_ptr<UrmaJetty> jetty;
    urma_target_jetty_t *targetJetty = nullptr;
    RETURN_IF_NOT_OK(AcquireSendLaneFromConnection(connection, jetty, targetJetty));
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(targetJetty != nullptr, K_RUNTIME_ERROR,
                                         "Batch Get got empty remote target Jetty");
    laneLease = std::make_shared<UrmaSendLaneLease>(jetty, requestId_.load(std::memory_order_relaxed), connection);
    auto registerRc = urmaResource_->RegisterActiveSendLane(laneLease);
    if (registerRc.IsError()) {
        LOG_IF_ERROR(urmaResource_->RetireJetty(jetty),
                     "Failed to retire URMA send Jetty after lane registration failure");
        connection->OnTransferFinished(false);
        connection->ReleaseInflightSlot();
        laneLease.reset();
        return registerRc;
    }
    return Status::OK();
}

Status UrmaManager::UrmaWritePayload(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                                     const uint64_t &localSegSize, const uint64_t &localObjectAddress,
                                     const uint64_t &readOffset, const uint64_t &readSize, const uint64_t &metaDataSize,
                                     uint8_t srcChipId, uint8_t dstChipId, bool blocking,
                                     std::vector<uint64_t> &eventKeys, std::shared_ptr<EventWaiter> waiter,
                                     UrmaWriteFailure *failure,
                                     std::optional<UrmaLateCompletionContext> lateCompletionContext)
{
    return UrmaWritePayloadImpl(urmaInfo, localSegAddress, localSegSize, localObjectAddress, readOffset, readSize,
                                metaDataSize, srcChipId, dstChipId, blocking, eventKeys, nullptr, waiter, failure,
                                std::move(lateCompletionContext));
}

Status UrmaManager::UrmaWritePayloadWithLane(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                                             const uint64_t &localSegSize, const uint64_t &localObjectAddress,
                                             const uint64_t &readOffset, const uint64_t &readSize,
                                             const uint64_t &metaDataSize, uint8_t srcChipId, uint8_t dstChipId,
                                             bool blocking, std::vector<uint64_t> &eventKeys,
                                             const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                                             std::shared_ptr<EventWaiter> waiter, UrmaWriteFailure *failure,
                                             std::optional<UrmaLateCompletionContext> lateCompletionContext)
{
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        laneLease != nullptr, K_RUNTIME_ERROR,
        FormatString("Batch Get URMA send lane lease is null, remoteAddress=%s, clientId=%s",
                     urmaInfo.request_address().host().empty()
                         ? "unknown"
                         : HostPort(urmaInfo.request_address().host(), urmaInfo.request_address().port()).ToString(),
                     urmaInfo.client_id()));
    return UrmaWritePayloadImpl(urmaInfo, localSegAddress, localSegSize, localObjectAddress, readOffset, readSize,
                                metaDataSize, srcChipId, dstChipId, blocking, eventKeys, laneLease, waiter, failure,
                                std::move(lateCompletionContext));
}

Status UrmaManager::UrmaWritePayloadImpl(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                                         const uint64_t &localSegSize, const uint64_t &localObjectAddress,
                                         const uint64_t &readOffset, const uint64_t &readSize,
                                         const uint64_t &metaDataSize, uint8_t srcChipId, uint8_t dstChipId,
                                         bool blocking, std::vector<uint64_t> &eventKeys,
                                         const std::shared_ptr<UrmaSendLaneLease> &externalLaneLease,
                                         std::shared_ptr<EventWaiter> waiter, UrmaWriteFailure *failure,
                                         std::optional<UrmaLateCompletionContext> lateCompletionContext)
{
    eventKeys.clear();
    const auto startUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());

    const uint64_t segVa = urmaInfo.seg_va();
    const HostPort requestAddress(urmaInfo.request_address().host(), urmaInfo.request_address().port());
    const std::string remoteAddress = requestAddress.ToString();
    std::string remoteConnectionId = urmaInfo.client_id().empty() ? requestAddress.ToString() : urmaInfo.client_id();
    std::shared_ptr<UrmaConnection> connection;

    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor constAccessor;
    auto res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    if (!res && !urmaInfo.client_id().empty()) {
        remoteConnectionId = requestAddress.ToString();
        res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        res, K_RUNTIME_ERROR,
        FormatString("Failed to find jfr, remoteAddress=%s, clientId=%s",
                     requestAddress.Empty() ? "unknown" : remoteAddress, urmaInfo.client_id()));
    connection = constAccessor->second;
    constAccessor.release();
    l.unlock();
    if (externalLaneLease != nullptr) {
        CHECK_FAIL_RETURN_STATUS(!externalLaneLease->IsSealed() && externalLaneLease->GetJetty() != nullptr
                                     && externalLaneLease->GetConnection() == connection,
                                 K_INVALID, "URMA send lane is sealed or belongs to a different connection");
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        connection != nullptr, K_RUNTIME_ERROR,
        FormatString("Urma connection is null, remoteAddress=%s",
                     requestAddress.Empty() ? "unknown" : remoteAddress));
    const auto findConnectionEndUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());

    UrmaRemoteSegmentMap::const_accessor remoteSegAccessor;
    RETURN_IF_NOT_OK(connection->GetRemoteSeg(segVa, remoteSegAccessor));
    CHECK_FAIL_RETURN_STATUS(readOffset <= UINT64_MAX - urmaInfo.seg_data_offset(), K_OUT_OF_RANGE,
                             "URMA write offset overflows");
    RETURN_IF_NOT_OK(ValidateRemoteSpan(segVa, remoteSegAccessor->second->Raw()->seg.len,
                                        urmaInfo.seg_data_offset() + readOffset, readSize));
    const auto findRemoteSegmentEndUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());

    UrmaLocalSegmentMap::const_accessor localSegAccessor;
    auto segmentRc = GetOrRegisterSegment(localSegAddress, localSegSize, localSegAccessor);
    if (segmentRc.IsError()) {
        segmentRc.AppendMsg(FormatString("remoteAddress=%s", requestAddress.Empty() ? "unknown" : remoteAddress));
        LOG(ERROR) << segmentRc.ToString();
        return segmentRc;
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        localSegAccessor->second != nullptr, K_RUNTIME_ERROR,
        FormatString("Local segment is null, remoteAddress=%s",
                     requestAddress.Empty() ? "unknown" : remoteAddress));
    const auto registerLocalSegmentEndUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());

    UrmaWriteArgs writeLoopArgs;
    writeLoopArgs.connection = connection;
    writeLoopArgs.waiter = waiter;
    writeLoopArgs.remoteAddress = remoteAddress;
    writeLoopArgs.remoteSeg = remoteSegAccessor->second->Raw();
    writeLoopArgs.localSeg = localSegAccessor->second->Raw();
    writeLoopArgs.remoteDataAddress = segVa + urmaInfo.seg_data_offset() + readOffset;
    writeLoopArgs.localDataAddress = localObjectAddress + readOffset + metaDataSize;
    writeLoopArgs.size = readSize;
    writeLoopArgs.srcChipId = srcChipId;
    writeLoopArgs.dstChipId = dstChipId;
    writeLoopArgs.lateCompletionContext = std::move(lateCompletionContext);
    auto writeRc = UrmaWriteImpl(writeLoopArgs, eventKeys, externalLaneLease, failure);
    const auto postEndUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());

    // If it is blocking wait, we will wait for the write to finish here.
    if (blocking && writeRc.IsOk()) {
        auto remainingTime = []() { return RemainingTimeMs(); };
        auto errorHandler = [](Status &status) { return status; };
        writeRc = WaitFastUbTransportEventWithFailure(eventKeys, remainingTime, errorHandler, failure);
        if (writeRc.IsOk()) {
            eventKeys.clear();
        }
    }
    const auto endUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
    const auto findConnectionUs = findConnectionEndUs - startUs;
    const auto findRemoteSegmentUs = findRemoteSegmentEndUs - findConnectionEndUs;
    const auto registerLocalSegmentUs = registerLocalSegmentEndUs - findRemoteSegmentEndUs;
    const auto prepareAndPostUs = postEndUs - registerLocalSegmentEndUs;
    const auto waitUs = endUs - postEndUs;
    const auto totalUs = endUs - startUs;
    const auto thresholdUs = RuntimeConfig().urma_log_threshold_us;
    const bool isSlow = thresholdUs > 0 && totalUs >= thresholdUs;
    SLOW_LOG_IF_OR_VLOG(
        INFO, isSlow, 1,
        "[URMA_WRITE_PHASE] totalUs=" << totalUs << ", findConnectionUs=" << findConnectionUs
                                      << ", findRemoteSegmentUs=" << findRemoteSegmentUs
                                      << ", registerLocalSegmentUs=" << registerLocalSegmentUs
                                      << ", prepareAndPostUs=" << prepareAndPostUs << ", waitUs=" << waitUs
                                      << ", dataSize=" << readSize << ", blocking=" << blocking
                                      << ", status=" << writeRc.ToString());
    return writeRc;
}

Status UrmaManager::UrmaRead(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                             const uint64_t &localSegSize, const uint64_t &localObjectAddress, const uint64_t &dataSize,
                             const uint64_t &metaDataSize, std::vector<uint64_t> &keys)
{
    keys.clear();
    if (dataSize == 0) {
        return Status::OK();
    }
    const uint64_t segVa = urmaInfo.seg_va();
    const HostPort requestAddress(urmaInfo.request_address().host(), urmaInfo.request_address().port());
    const std::string remoteAddress = requestAddress.ToString();
    std::string remoteConnectionId = urmaInfo.client_id().empty() ? requestAddress.ToString() : urmaInfo.client_id();
    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor constAccessor;
    // The comm layer has already exchanged the jfr, and we should be able to locate the entry.
    auto res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    if (!res && !urmaInfo.client_id().empty()) {
        remoteConnectionId = requestAddress.ToString();
        res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(res, K_RUNTIME_ERROR,
                                         FormatString("Failed to find jfr from %s", remoteConnectionId));
    auto connection = constAccessor->second;
    constAccessor.release();
    l.unlock();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(connection != nullptr, K_RUNTIME_ERROR, "Urma connection is null");
    UrmaRemoteSegmentMap::const_accessor remoteSegAccessor;
    RETURN_IF_NOT_OK(connection->GetRemoteSeg(segVa, remoteSegAccessor));
    RETURN_IF_NOT_OK(ValidateRemoteSpan(segVa, remoteSegAccessor->second->Raw()->seg.len,
                                        urmaInfo.seg_data_offset(), dataSize));

    UrmaLocalSegmentMap::const_accessor localSegAccessor;
    RETURN_IF_NOT_OK(GetOrRegisterSegment(localSegAddress, localSegSize, localSegAccessor));

    urma_jfs_wr_flag_t flag{};
    flag.bs.complete_enable = 1;

    const auto maxReadSize = std::min<uint64_t>(urmaResource_->GetMaxReadSize(), UINT32_MAX);
    CHECK_FAIL_RETURN_STATUS(maxReadSize > 0, K_RUNTIME_ERROR, "URMA max read size is zero");
    uint64_t readOffset = 0;
    uint64_t remainSize = dataSize;
    std::shared_ptr<UrmaJetty> jetty;
    urma_target_jetty_t *targetJetty = nullptr;
    RETURN_IF_NOT_OK(AcquireSendLaneFromConnection(connection, jetty, targetJetty));
    auto laneLease = std::make_shared<UrmaSendLaneLease>(jetty, requestId_.load(std::memory_order_relaxed), connection);
    auto registerRc = urmaResource_->RegisterActiveSendLane(laneLease);
    if (registerRc.IsError()) {
        LOG_IF_ERROR(urmaResource_->RetireJetty(jetty),
                     "Failed to retire URMA send Jetty after lane registration failure");
        connection->OnTransferFinished(false);
        connection->ReleaseInflightSlot();
        return registerRc;
    }
    bool laneLeaseSealed = false;
    auto sealLaneLease = [this, &laneLease, &laneLeaseSealed]() {
        if (laneLeaseSealed) {
            return Status::OK();
        }
        laneLeaseSealed = true;
        return SealSendLaneLease(laneLease);
    };
    Raii sealOnExit([&sealLaneLease]() { LOG_IF_ERROR(sealLaneLease(), "Failed to seal URMA read lane lease"); });
    auto cleanupSubmittedEvents = [this, &keys, &sealLaneLease]() {
        LOG_IF_ERROR(sealLaneLease(), "Failed to seal URMA read lane lease during cleanup");
        if (keys.empty()) {
            return;
        }
        auto remainingTime = []() { return RemainingTimeMs(); };
        auto errorHandler = [](Status &status) { return status; };
        LOG_IF_ERROR(WaitFastUbTransportEvent(keys, remainingTime, errorHandler),
                     "Failed to cleanup submitted URMA read events");
        keys.clear();
    };
    while (remainSize > 0) {
        const uint64_t readSize = std::min(remainSize, maxReadSize);
        const uint64_t key = GenerateReqId();
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(localSegAccessor->second != nullptr, K_RUNTIME_ERROR,
                                             "Local segment is null");
        std::shared_ptr<UrmaEvent> event;
        auto createRc = CreateEvent(key, connection, laneLease, remoteAddress, readSize, UrmaEvent::OperationType::READ,
                                   nullptr, nullptr, &event);
        if (createRc.IsError()) {
            cleanupSubmittedEvents();
            return createRc;
        }
        event->SetDstChipId(static_cast<uint8_t>(urmaInfo.chip_id()));
        laneLease->AddWr();
        urma_status_t ret = PostJettyRw(
            jetty, URMA_OPC_READ, targetJetty, remoteSegAccessor->second->Raw(), localSegAccessor->second->Raw(),
            segVa + urmaInfo.seg_data_offset() + readOffset, localObjectAddress + metaDataSize + readOffset, readSize,
            flag, key, false, INVALID_CHIP_ID, INVALID_CHIP_ID);
        if (ret != URMA_SUCCESS) {
            LOG_IF_ERROR(urmaResource_->CancelActiveSendLane(laneLease), "Failed to cancel unaccepted URMA read WR");
            DeleteEvent(key);
            cleanupSubmittedEvents();
            const auto srcAddress = localUrmaInfo_.localAddress.ToString();
            const std::string readErrMsg = FormatString(
                "[URMA_READ]: [urma_request_id:%zu] call urma_post_jetty_send_wr failed, "
                "ret: %d, srcAddress=%s, targetAddress=%s, dataSize=%zu, suggest: %s",
                key, ret, srcAddress.c_str(), remoteAddress.c_str(), static_cast<size_t>(readSize),
                URMA_ERROR_SUGGEST);
            LOG_EVERY_N(ERROR, FAILURE_LOG_RATE) << readErrMsg;
            return Status(K_URMA_ERROR, std::move(readErrMsg));
        }

        remainSize -= readSize;
        readOffset += readSize;

        keys.emplace_back(key);
    }
    return Status::OK();
}

Status UrmaManager::UrmaGatherWrite(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                                    bool blocking, std::vector<uint64_t> &eventKeys,
                                    std::optional<UrmaLateCompletionContext> lateCompletionContext,
                                    const UrmaRemoteAddrPb *urmaInfo)
{
    return UrmaGatherWriteImpl(remoteInfo, objInfos, blocking, eventKeys, nullptr,
                               std::move(lateCompletionContext), urmaInfo);
}

Status UrmaManager::UrmaGatherWriteWithLane(const RemoteSegInfo &remoteInfo,
                                            const std::vector<LocalSgeInfo> &objInfos, bool blocking,
                                            std::vector<uint64_t> &eventKeys,
                                            const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                                            std::optional<UrmaLateCompletionContext> lateCompletionContext)
{
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        laneLease != nullptr, K_RUNTIME_ERROR,
        FormatString("Batch Get URMA send lane lease is null, remoteAddress=%s",
                     remoteInfo.host.empty() ? "unknown" : HostPort(remoteInfo.host, remoteInfo.port).ToString()));
    return UrmaGatherWriteImpl(remoteInfo, objInfos, blocking, eventKeys, laneLease,
                               std::move(lateCompletionContext));
}

Status UrmaManager::ResolveGatherWriteConnection(const UrmaRemoteAddrPb *urmaInfo, UrmaGatherWriteContext &context)
{
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    const bool foundByClient = urmaInfo != nullptr && !urmaInfo->client_id().empty() &&
                               urmaConnectionMap_.find(context.connectionAccessor, urmaInfo->client_id());
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        foundByClient || urmaConnectionMap_.find(context.connectionAccessor, context.remoteAddress),
        K_RUNTIME_ERROR, FormatString("Failed to find jfr from %s", context.remoteAddress));
    context.connection = context.connectionAccessor->second;
    context.connectionAccessor.release();
    return Status::OK();
}

Status UrmaManager::InitGatherWriteContext(const RemoteSegInfo &remoteInfo, size_t sgeNum,
                                           const std::shared_ptr<UrmaSendLaneLease> &externalLaneLease,
                                           UrmaGatherWriteContext &context, const UrmaRemoteAddrPb *urmaInfo)
{
    constexpr size_t wrSgeMaxNum = 13;
    const HostPort requestAddress(remoteInfo.host, remoteInfo.port);
    context.remoteAddress = requestAddress.ToString();
    if (externalLaneLease != nullptr) {
        CHECK_FAIL_RETURN_STATUS(!externalLaneLease->IsSealed() && externalLaneLease->GetJetty() != nullptr,
                                 K_INVALID, "URMA gather lane is sealed or inactive");
        context.connection = externalLaneLease->GetConnection();
        CHECK_FAIL_RETURN_STATUS(context.connection && context.connection->GetUrmaJfrInfo().localAddress == requestAddress,
                                 K_INVALID, "URMA gather lane belongs to a different peer");
    } else {
        RETURN_IF_NOT_OK(ResolveGatherWriteConnection(urmaInfo, context));
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        context.connection != nullptr, K_RUNTIME_ERROR,
        FormatString("Urma connection is null, remoteAddress=%s",
                     requestAddress.Empty() ? "unknown" : context.remoteAddress));
    RETURN_IF_NOT_OK(context.connection->GetRemoteSeg(remoteInfo.segAddr, context.remoteSegAccessor));

    const size_t dstSgeNum = (sgeNum + wrSgeMaxNum - 1) / wrSgeMaxNum;
    context.srcSgeList.resize(sgeNum);
    context.dstSgeList.resize(dstSgeNum);
    context.wrList.resize(dstSgeNum);
    context.transmittedSrcChipIds.resize(dstSgeNum, INVALID_CHIP_ID);
    context.createdEventKeys.reserve(dstSgeNum);
    context.submittedEventKeys.reserve(dstSgeNum);

    context.ownsLaneLease = externalLaneLease == nullptr;
    context.laneLease = externalLaneLease;
    if (context.ownsLaneLease) {
        RETURN_IF_NOT_OK(AcquireSendLaneFromConnection(context.connection, context.jetty, context.targetJetty));
        context.laneLease = std::make_shared<UrmaSendLaneLease>(
            context.jetty, requestId_.load(std::memory_order_relaxed), context.connection);
        auto registerRc = urmaResource_->RegisterActiveSendLane(context.laneLease);
        if (registerRc.IsError()) {
            LOG_IF_ERROR(urmaResource_->RetireJetty(context.jetty),
                         "Failed to retire URMA send Jetty after lane registration failure");
            context.connection->OnTransferFinished(false);
            context.connection->ReleaseInflightSlot();
            return registerRc;
        }
    } else {
        context.jetty = externalLaneLease->GetJetty();
        context.targetJetty = context.connection->GetTargetJetty();
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(context.jetty != nullptr, K_RUNTIME_ERROR,
                                         "Batch Get URMA gather send lane Jetty is null");
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(context.targetJetty != nullptr, K_RUNTIME_ERROR,
                                         "Gather write got empty remote Jetty");

    return Status::OK();
}

uint8_t UrmaManager::SelectDominantGatherSrcChipId(const std::vector<LocalSgeInfo> &objInfos, size_t begin, size_t end)
{
    if (begin >= end || end > objInfos.size()) {
        return INVALID_CHIP_ID;
    }
    std::array<uint64_t, URMA_AFFINITY_SRC_CHIP_MAX + 1> bytesByChip{};
    uint8_t dominantChipId = INVALID_CHIP_ID;
    uint64_t dominantBytes = 0;
    for (size_t i = begin; i < end; ++i) {
        const auto chipId = objInfos[i].srcChipId;
        if (chipId < URMA_AFFINITY_SRC_CHIP_MIN || chipId > URMA_AFFINITY_SRC_CHIP_MAX) {
            continue;
        }
        bytesByChip[chipId] += objInfos[i].writeSize;
        if (bytesByChip[chipId] > dominantBytes) {
            dominantChipId = chipId;
            dominantBytes = bytesByChip[chipId];
        }
    }
    return dominantChipId;
}

Status UrmaManager::AppendGatherWriteRequest(
    const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos, size_t dstSgeIdx, size_t &srcSgeIdx,
    const std::optional<UrmaLateCompletionContext> &lateCompletionContext, UrmaGatherWriteContext &context)
{
    constexpr size_t wrSgeMaxNum = 13;
    const auto srcSgeStart = srcSgeIdx;
    const auto maxWriteSize = std::min<uint64_t>(urmaResource_->GetMaxWriteSize(), UINT32_MAX);
    uint64_t singleDstWriteSize = 0;
    while (srcSgeIdx < objInfos.size()) {
        const auto &element = objInfos[srcSgeIdx];
        CHECK_FAIL_RETURN_STATUS(element.writeSize <= maxWriteSize - singleDstWriteSize, K_OUT_OF_RANGE,
                                 "URMA gather write exceeds the device write size limit");
        UrmaLocalSegmentMap::const_accessor localSegAccessor;
        auto segmentRc = GetOrRegisterSegment(element.segAddr, element.segSize, localSegAccessor);
        if (segmentRc.IsError()) {
            segmentRc.AppendMsg(FormatString("remoteAddress=%s",
                remoteInfo.host.empty() ? "unknown" : context.remoteAddress));
            LOG(ERROR) << segmentRc.ToString();
            return segmentRc;
        }
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            localSegAccessor->second != nullptr, K_RUNTIME_ERROR,
            FormatString("Local segment is null, remoteAddress=%s",
                remoteInfo.host.empty() ? "unknown" : context.remoteAddress));
        auto &srcSge = context.srcSgeList[srcSgeIdx];
        srcSge = {};
        srcSge.addr = element.sgeAddr;
        srcSge.len = static_cast<uint32_t>(element.writeSize);
        srcSge.tseg = localSegAccessor->second->Raw();
        srcSge.user_tseg = nullptr;
        singleDstWriteSize += context.srcSgeList[srcSgeIdx].len;
        if (++srcSgeIdx % wrSgeMaxNum == 0) {
            break;
        }
    }

    urma_sg_t srcSg = { .sge = &context.srcSgeList[srcSgeStart],
                        .num_sge = static_cast<uint32_t>(srcSgeIdx - srcSgeStart) };
    CHECK_FAIL_RETURN_STATUS(context.totalWriteSize <= UINT64_MAX - remoteInfo.segOffset, K_OUT_OF_RANGE,
                             "URMA gather offset overflows");
    RETURN_IF_NOT_OK(ValidateRemoteSpan(remoteInfo.segAddr, context.remoteSegAccessor->second->Raw()->seg.len,
                                        remoteInfo.segOffset + context.totalWriteSize, singleDstWriteSize));
    auto &dstSge = context.dstSgeList[dstSgeIdx];
    dstSge = {};
    dstSge.addr = remoteInfo.segAddr + remoteInfo.segOffset + context.totalWriteSize;
    dstSge.len = static_cast<uint32_t>(singleDstWriteSize);
    dstSge.tseg = context.remoteSegAccessor->second->Raw();
    dstSge.user_tseg = nullptr;
    context.totalWriteSize += singleDstWriteSize;
    urma_sg_t dstSg = { .sge = &context.dstSgeList[dstSgeIdx], .num_sge = 1 };
    const auto dominantSrcChipId = SelectDominantGatherSrcChipId(objInfos, srcSgeStart, srcSgeIdx);
    return CreateGatherWriteEvent(dstSgeIdx, singleDstWriteSize, dominantSrcChipId, remoteInfo.dstChipId, srcSg, dstSg,
                                  lateCompletionContext, context);
}

Status UrmaManager::CreateGatherWriteEvent(
    size_t dstSgeIdx, uint64_t writeSize, uint8_t transmittedSrcChipId, uint8_t dstChipId,
    const urma_sg_t &srcSg, const urma_sg_t &dstSg,
    const std::optional<UrmaLateCompletionContext> &lateCompletionContext, UrmaGatherWriteContext &context)
{
    urma_jfs_wr_flag_t flag = { .value = 0 };
    flag.bs.complete_enable = 1;
    const bool firstPost = dstSgeIdx == 0;
    const uint64_t selectionWrCount = firstPost ? context.wrList.size() : 1;
    const auto numaConfig =
        ResolveNumaPostConfig(transmittedSrcChipId, dstChipId, firstPost, context.logicalWriteChipId, selectionWrCount,
                              firstPost ? INVALID_CHIP_ID : context.logicalWriteCandidateChipId);
    context.logicalWriteChipId = numaConfig.srcChipId;
    if (firstPost) {
        context.logicalWriteCandidateChipId = numaConfig.candidateChipId;
    }
    flag.bs.has_drv_ext = numaConfig.enabled ? 1 : 0;
    urma_rw_wr_t rw = { .src = srcSg, .dst = dstSg, .target_hint = 0, .notify_data = 0 };
    const uint64_t requestId = GenerateReqId();
    auto &bondpWr = context.wrList[dstSgeIdx];
    bondpWr = bondp_jfs_wr_t{};
    auto &wr = bondpWr.base;
    wr.opcode = URMA_OPC_WRITE;
    wr.flag = flag;
    wr.tjetty = context.targetJetty;
    wr.user_ctx = requestId;
    wr.rw = rw;
    wr.next = nullptr;
    bondpWr.src_chip_id = numaConfig.srcChipId;
    bondpWr.dst_chip_id = dstChipId;
    context.transmittedSrcChipIds[dstSgeIdx] = transmittedSrcChipId;
    std::shared_ptr<UrmaEvent> event;
    RETURN_IF_NOT_OK(CreateEvent(requestId, context.connection, context.laneLease, context.remoteAddress, writeSize,
                                 UrmaEvent::OperationType::WRITE, numaConfig.inflightCounter, nullptr, &event,
                                 lateCompletionContext, true));
    event->SetSendChipId(numaConfig.srcChipId);
    event->SetDstChipId(dstChipId);
    context.laneLease->AddWr();
    context.createdEventKeys.emplace_back(requestId);
    if (dstSgeIdx > 0) {
        context.wrList[dstSgeIdx - 1].base.next = &wr;
    }
    return Status::OK();
}

Status UrmaManager::BuildGatherWriteRequests(
    const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
    const std::optional<UrmaLateCompletionContext> &lateCompletionContext, UrmaGatherWriteContext &context)
{
    size_t srcSgeIdx = 0;
    for (size_t dstSgeIdx = 0; dstSgeIdx < context.wrList.size(); ++dstSgeIdx) {
        auto rc = AppendGatherWriteRequest(remoteInfo, objInfos, dstSgeIdx, srcSgeIdx, lateCompletionContext, context);
        if (rc.IsError()) {
            CleanupGatherWriteEvents(context, 0);
            return rc;
        }
    }
    return Status::OK();
}

Status UrmaManager::SealGatherWriteLane(UrmaGatherWriteContext &context)
{
    if (context.laneLeaseSealed) {
        return Status::OK();
    }
    context.laneLeaseSealed = true;
    return SealSendLaneLease(context.laneLease);
}

void UrmaManager::CleanupGatherWriteEvents(UrmaGatherWriteContext &context, size_t submittedCount)
{
    submittedCount = std::min(submittedCount, context.createdEventKeys.size());
    for (size_t i = submittedCount; i < context.createdEventKeys.size(); ++i) {
        LOG_IF_ERROR(urmaResource_->CancelActiveSendLane(context.laneLease),
                     "Failed to cancel unaccepted URMA gather WR");
        DeleteEvent(context.createdEventKeys[i]);
    }
    context.submittedEventKeys.assign(context.createdEventKeys.begin(),
                                      context.createdEventKeys.begin() + submittedCount);
    if (context.ownsLaneLease) {
        LOG_IF_ERROR(SealGatherWriteLane(context), "Failed to seal URMA gather write lane lease during cleanup");
    }
    if (context.submittedEventKeys.empty()) {
        return;
    }
    auto remainingTime = []() { return RemainingTimeMs(); };
    auto errorHandler = [](Status &status) { return status; };
    LOG_IF_ERROR(WaitFastUbTransportEvent(context.submittedEventKeys, remainingTime, errorHandler),
                 "Failed to cleanup submitted URMA gather write events");
    context.submittedEventKeys.clear();
}

size_t UrmaManager::ResolveSubmittedGatherWriteCount(const RemoteSegInfo &remoteInfo, const urma_jfs_wr_t *badWr,
                                                     const UrmaGatherWriteContext &context) const
{
    if (badWr != nullptr) {
        for (size_t i = 0; i < context.wrList.size(); ++i) {
            if (badWr == &context.wrList[i].base) {
                return i;
            }
        }
    }
    const auto srcAddress = localUrmaInfo_.localAddress.ToString();
    if (badWr == nullptr) {
        LOG(WARNING) << "[URMA_WRITE]: provider post failed without bad_wr; treating all gather-write events as "
                        "potentially accepted, srcAddress="
                     << srcAddress << ", targetAddress=" << context.remoteAddress
                     << ", dataSize=" << static_cast<size_t>(context.totalWriteSize)
                     << ", dstChipId=" << static_cast<uint32_t>(remoteInfo.dstChipId);
    } else {
        LOG(WARNING) << "[URMA_WRITE]: provider returned a bad_wr outside the submitted WR chain; "
                     << "treating all gather-write events as potentially accepted, srcAddress=" << srcAddress
                     << ", targetAddress=" << context.remoteAddress
                     << ", dataSize=" << static_cast<size_t>(context.totalWriteSize)
                     << ", dstChipId=" << static_cast<uint32_t>(remoteInfo.dstChipId);
    }
    return context.createdEventKeys.size();
}

Status UrmaManager::PostGatherWriteRequests(const RemoteSegInfo &remoteInfo, UrmaGatherWriteContext &context)
{
    auto gatherPermit = context.jetty->TryAcquirePostPermit();
    if (!gatherPermit) {
        CleanupGatherWriteEvents(context, 0);
        RETURN_STATUS(K_URMA_TRY_AGAIN, "URMA gather-write Jetty is closing");
    }
    urma_jfs_wr_t *badWr = nullptr;
    Timer timer;
    auto ret = ds_urma_post_jetty_send_wr(gatherPermit.Raw(), &context.wrList[0].base, &badWr);

    if (ret == URMA_SUCCESS) {
        for (size_t i = 0; i < context.wrList.size(); ++i) {
            const auto &wr = context.wrList[i];
            RecordNumaWriteChipCounts(wr.src_chip_id, wr.dst_chip_id);
            if (wr.base.flag.bs.has_drv_ext != 0) {
                RecordNumaWriteSourceSwitchCount(context.transmittedSrcChipIds[i], wr.src_chip_id);
            }
        }
        return Status::OK();
    }
    const size_t submittedCount = ResolveSubmittedGatherWriteCount(remoteInfo, badWr, context);
    for (size_t i = 0; i < submittedCount; ++i) {
        const auto &wr = context.wrList[i];
        RecordNumaWriteChipCounts(wr.src_chip_id, wr.dst_chip_id);
        if (wr.base.flag.bs.has_drv_ext != 0) {
            RecordNumaWriteSourceSwitchCount(context.transmittedSrcChipIds[i], wr.src_chip_id);
        }
    }
    CleanupGatherWriteEvents(context, submittedCount);
    const auto srcAddress = localUrmaInfo_.localAddress.ToString();
    auto message = FormatString("[URMA_WRITE]: call urma_post_jetty_send_wr failed, ret: %d, "
                                "srcAddress=%s, targetAddress=%s, dataSize=%zu, dstChipId=%u, suggest: %s",
                                ret, srcAddress.c_str(), context.remoteAddress.c_str(),
                                static_cast<size_t>(context.totalWriteSize),
                                static_cast<uint32_t>(remoteInfo.dstChipId), URMA_ERROR_SUGGEST);
    Status rc(K_URMA_ERROR, __LINE__, __FILE__, std::move(message));
    rc.WithExtra(std::to_string(static_cast<int>(ret)));
    LOG(ERROR) << rc.ToString();
    return rc;
}

Status UrmaManager::UrmaGatherWriteImpl(const RemoteSegInfo &remoteInfo,
                                        const std::vector<LocalSgeInfo> &objInfos, bool blocking,
                                        std::vector<uint64_t> &eventKeys,
                                        const std::shared_ptr<UrmaSendLaneLease> &externalLaneLease,
                                        std::optional<UrmaLateCompletionContext> lateCompletionContext,
                                        const UrmaRemoteAddrPb *urmaInfo)
{
    eventKeys.clear();
    if (objInfos.empty()) {
        return Status::OK();
    }
    UrmaGatherWriteContext context;
    RETURN_IF_NOT_OK(InitGatherWriteContext(remoteInfo, objInfos.size(), externalLaneLease, context, urmaInfo));
    Raii sealOnExit([this, &context]() {
        if (context.ownsLaneLease) {
            LOG_IF_ERROR(SealGatherWriteLane(context), "Failed to seal URMA gather write lane lease");
        }
    });
    RETURN_IF_NOT_OK(BuildGatherWriteRequests(remoteInfo, objInfos, lateCompletionContext, context));
    RETURN_IF_NOT_OK(PostGatherWriteRequests(remoteInfo, context));

    eventKeys = context.createdEventKeys;
    if (blocking) {
        auto remainingTime = []() { return RemainingTimeMs(); };
        auto errorHandler = [](Status &status) { return status; };
        RETURN_IF_NOT_OK(WaitFastUbTransportEvent(eventKeys, remainingTime, errorHandler));
        eventKeys.clear();
    }
    return Status::OK();
}

void UrmaManager::ReleaseClientConnection(const std::string &address,
                                          const std::shared_ptr<UrmaConnection> &owner)
{
    if (owner == nullptr) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "Skip releasing URMA client connection with an empty owner, remoteAddress: " << address;
        return;
    }
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    TbbUrmaConnectionMap::accessor accessor;
    if (!urmaConnectionMap_.find(accessor, address)) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "Skip releasing URMA client connection absent from the map, remoteAddress: " << address;
        return;
    }
    if (accessor->second != owner) {
        LOG(WARNING) << "Skip releasing replaced URMA client connection owner, remoteAddress: " << address;
        return;
    }
    if (owner->clientOwners_ == 0) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "Skip releasing URMA client connection with zero retained owners, remoteAddress: " << address;
        return;
    }
    if (--owner->clientOwners_ != 0 || owner->workerOwned_.load(std::memory_order_relaxed)) {
        return;
    }
    urmaConnectionMap_.erase(accessor);
    // In-flight lane leases can still own this generation and its imported resources.
}

void UrmaManager::SweepOrphanClientConnections(uint64_t nowMs, bool stopAware)
{
    std::vector<RemovedOrphanConnection> removed;
    removed.reserve(ORPHAN_SWEEP_BATCH);
    {
        std::unique_lock<std::shared_timed_mutex> lock(remoteMapMutex_, std::defer_lock);
        if (stopAware) {
            while (!serverStop_.load(std::memory_order_acquire)
                   && !lock.try_lock_for(std::chrono::milliseconds(ORPHAN_SWEEP_LOCK_WAIT_MS))) {
            }
            if (serverStop_.load(std::memory_order_acquire)) {
                return;
            }
        } else {
            lock.lock();
        }
        CollectExpiredOrphanConnections(nowMs, removed);
    }
    for (const auto &entry : removed) {
        LOG(INFO) << "[URMA_CONNECTION_SWEEP] Remove idle orphan client connection, key=" << entry.key
                  << ", remoteInstanceId=" << entry.connection->GetUrmaJfrInfo().uniqueInstanceId
                  << ", mapSize=" << entry.mapSize;
    }
}

void UrmaManager::CollectExpiredOrphanConnections(uint64_t nowMs, std::vector<RemovedOrphanConnection> &removed)
{
    const auto expired = [nowMs](const std::shared_ptr<UrmaConnection> &connection) {
        constexpr auto ttlMs = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(ORPHAN_CONN_TTL).count());
        const auto lastActiveMs = connection->lastActiveMs_.load(std::memory_order_relaxed);
        return nowMs > lastActiveMs && nowMs - lastActiveMs > ttlMs && connection->Inflight() == 0;
    };
    std::unordered_set<std::string> ownedKeys;
    {
        std::lock_guard<std::mutex> clientLock(clientIdMutex_);
        ownedKeys.reserve(clientConnectionOwners_.size());
        for (const auto &entry : clientConnectionOwners_) {
            ownedKeys.insert(entry.first);
        }
    }
    std::vector<std::string> candidates;
    candidates.reserve(ORPHAN_SWEEP_BATCH);
    for (const auto &entry : urmaConnectionMap_) {
        const auto &connection = entry.second;
        if (candidates.size() < ORPHAN_SWEEP_BATCH && connection != nullptr
            && !connection->GetUrmaJfrInfo().clientId.empty() && ownedKeys.count(entry.first) == 0
            && expired(connection)) {
            candidates.emplace_back(entry.first);
        }
    }
    for (const auto &key : candidates) {
        TbbUrmaConnectionMap::accessor accessor;
        if (!urmaConnectionMap_.find(accessor, key) || accessor->second == nullptr || !expired(accessor->second)) {
            continue;
        }
        removed.push_back({key, accessor->second, urmaConnectionMap_.size()});
        urmaConnectionMap_.erase(accessor);
    }
}

Status UrmaManager::RemoveRemoteResources(const std::string &connectionKey)
{
    std::shared_ptr<UrmaConnection> removedConnection;
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    return RemoveRemoteResourcesLocked(connectionKey, removedConnection);
}

Status UrmaManager::RemoveRemoteResourcesLocked(const std::string &connectionKey,
                                                std::shared_ptr<UrmaConnection> &removedConnection)
{
    TbbUrmaConnectionMap::accessor connectionAccessor;
    if (!urmaConnectionMap_.find(connectionAccessor, connectionKey)) {
        const auto msg = FormatString(
            "Skip removing URMA resources, connection key %s not found; may be already "
            "cleaned up or not established",
            connectionKey.c_str());
        LOG(INFO) << msg;
        RETURN_STATUS(K_NOT_FOUND, msg);
    }
    LOG(INFO) << "Remove UrmaConnection for " << connectionKey;
    removedConnection = connectionAccessor->second;
    urmaConnectionMap_.erase(connectionAccessor);

    return Status::OK();
}

Status UrmaManager::RemoveRemoteDevice(const std::string &deviceId)
{
    return RemoveRemoteResources(deviceId);
}

Status UrmaManager::StrToEid(const std::string &eid, urma_eid_t &out)
{
    CHECK_FAIL_RETURN_STATUS(eid.size() == URMA_EID_SIZE, K_RUNTIME_ERROR,
                             FormatString("Eid size mismatch, expected: %d, actual: %d", URMA_EID_SIZE, eid.size()));
    auto rc = memcpy_s(out.raw, URMA_EID_SIZE, eid.data(), eid.size());
    CHECK_FAIL_RETURN_STATUS(rc == EOK, K_RUNTIME_ERROR,
                             FormatString("Unable to copy %d bytes, rc = %d, errno = %d", URMA_EID_SIZE, rc, errno));
    return Status::OK();
}

Status UrmaManager::CheckUrmaConnectionStable(const std::string &hostAddress, const std::string &instanceId,
                                              const std::string &fallbackAddress)
{
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor constAccessor;
    bool found = urmaConnectionMap_.find(constAccessor, hostAddress);
    bool resolvedByFallback = false;
    if (!found && !fallbackAddress.empty() && fallbackAddress != hostAddress) {
        // AcquireSendLane resolves a missing client-id key through the peer address; mirror that so a
        // connection registered under the address is not reported as missing. Deliberately restricted to
        // the "no existing connection" branch: an address-keyed hit must never mask a stale instance id,
        // which is a real inconsistency and must stay visible.
        found = urmaConnectionMap_.find(constAccessor, fallbackAddress);
        resolvedByFallback = found;
        if (found) {
            LOG_EVERY_N(INFO, K_URMA_WARNING_LOG_EVERY_N)
                << "[URMA] Connection resolved by fallback address, connection key: " << hostAddress
                << ", fallback: " << fallbackAddress;
        }
    }
    if (!found) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_NEED_CONNECT] No existing connection for remoteAddress: " << hostAddress
            << ", fallbackAddress: " << (fallbackAddress.empty() ? "NONE" : fallbackAddress)
            << ", remoteInstanceId=" << (instanceId.empty() ? "UNKNOWN" : instanceId) << ", requires creation.";
        RETURN_STATUS(K_URMA_NEED_CONNECT, "No existing connection requires creation.");
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        constAccessor->second != nullptr, K_RUNTIME_ERROR,
        FormatString("Urma connection is null. remoteAddress=%s, remoteInstanceId=%s", hostAddress.c_str(),
                     instanceId.empty() ? "UNKNOWN" : instanceId.c_str()));
    if (constAccessor->second->IsCircuitBroken()) {
        if (instanceId.empty() || instanceId == constAccessor->second->GetUrmaJfrInfo().uniqueInstanceId) {
            // A connection resolved through the fallback address is not the one the request key owns, and
            // K_URMA_TRY_AGAIN is outside both the worker-side remap and the read path's
            // K_URMA_NEED_CONNECT self-heal, so reporting it here would turn a recoverable miss into a hard
            // read failure. Report "needs connect" instead — the same code this state produces when no
            // fallback was consulted — so callers can rebuild the data plane.
            CHECK_FAIL_RETURN_STATUS(resolvedByFallback || constAccessor->second->CanReconnect(), K_URMA_TRY_AGAIN,
                                     "Peer circuit-broken; reconnect cooldown has not elapsed");
        }
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_NEED_CONNECT] Connection circuit-broken for remoteAddress: " << hostAddress
            << ", remoteInstanceId=" << (instanceId.empty() ? "UNKNOWN" : instanceId) << ", need reconnect.";
        RETURN_STATUS(K_URMA_NEED_CONNECT, "Urma connection is circuit-broken and needs to be reconnected!");
    }
    if (!instanceId.empty()) {
        const auto &cachedInstanceId = constAccessor->second->GetUrmaJfrInfo().uniqueInstanceId;
        if (cachedInstanceId != instanceId) {
            LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
                << "[URMA_NEED_CONNECT] Connection stale for remoteAddress: " << hostAddress
                << ", cachedRemoteInstanceId=" << cachedInstanceId << ", requestRemoteInstanceId=" << instanceId
                << ", need reconnect.";
            RETURN_STATUS(K_URMA_NEED_CONNECT, "Urma connect has disconnected and needs to be reconnected!");
        }
        return Status::OK();
    }
    LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
        << "[URMA_NEED_CONNECT] Connection unstable for remoteAddress: " << hostAddress
        << ", remoteInstanceId=UNKNOWN, need to reconnect.";
    RETURN_STATUS(K_URMA_NEED_CONNECT, "Urma connect unstable, need to reconnect!");
}

Status UrmaManager::ProcessHandshakePeer(const UrmaHandshakeReqPb &req, UrmaHandshakeRspPb *rsp)
{
    UrmaJfrInfo urmaInfo;
    RETURN_IF_NOT_OK(urmaInfo.FromProto(req));
    LOG(INFO) << "Start import remote jetty, remote urma info: " << urmaInfo.ToString()
              << ", local address:" << localUrmaInfo_.localAddress;
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    if (localUrmaInfo_.localAddress != urmaInfo.localAddress || !req.client_id().empty()) {
        uint32_t localJettyId = 0;

        RETURN_IF_NOT_OK(ImportRemoteJettyLocked(urmaInfo, req, localJettyId));
        if (rsp != nullptr) {
            auto localInfo = localUrmaInfo_;
            localInfo.jfrId = localJettyId;
            std::shared_ptr<UrmaJetty> localRecvJetty;
            const std::string remoteConnectionId =
                urmaInfo.clientId.empty() ? urmaInfo.localAddress.ToString() : urmaInfo.clientId;
            RETURN_IF_NOT_OK(GetLocalJetty(remoteConnectionId, localRecvJetty, JettyType::RECV));
            urma_rjetty_t *rjetty = nullptr;
            uint32_t rjettyLen = 0;
            urma_status_t urmaStatus = ds_urma_get_rjetty(localRecvJetty->Raw(), &rjetty, &rjettyLen);
            Raii releaseRjetty([&rjetty]() {
                if (rjetty != nullptr) ds_urma_put_rjetty(rjetty);
            });
            if (urmaStatus == URMA_SUCCESS && rjetty != nullptr && rjettyLen > 0) {
                localInfo.rjettyBuf.assign(reinterpret_cast<const char *>(rjetty), rjettyLen);
                LOG(INFO) << "[URMA_CONNECT] Got delegated rjetty context for response, length=" << rjettyLen;
            } else {
                LOG(WARNING) << "[URMA_CONNECT] Failed to get delegated rjetty context for response, status="
                             << urmaStatus << ", fallback to legacy handshake";
            }
            localInfo.ToProto(*rsp->mutable_hand_shake());
            RETURN_IF_NOT_OK(GetSegmentInfo(*rsp));
        }
    }

    RegisterClientMapping(req.client_entity_id(), req.client_id());
    if (!req.client_id().empty() && req.client_entity_id().empty()) {
        LOG(INFO) << "[URMA_CONNECTION_HANDSHAKE] Routed data-plane client handshake succeeded, key="
                  << req.client_id() << ", remoteInstanceId=" << urmaInfo.uniqueInstanceId;
    }
    return Status::OK();
}

Status UrmaManager::ImportRecoveryProbeHandshake(const UrmaHandshakeReqPb &req)
{
    return ProcessHandshakePeer(req, nullptr);
}

Status UrmaManager::ExchangeJfr(const UrmaHandshakeReqPb &req, UrmaHandshakeRspPb &rsp)
{
    return ProcessHandshakePeer(req, &rsp);
}

bool UrmaManager::IsUbNumaAffinityConfigured() const
{
    return ubNumaAffinityEnabled_;
}

void UrmaManager::RegisterClientMapping(const std::string &entityId, const std::string &connectionKey)
{
    if (entityId.empty() || connectionKey.empty()) {
        return;
    }
    std::lock_guard<std::mutex> lock(clientIdMutex_);
    auto &previous = clientIdMapping_[entityId];
    if (previous == connectionKey) {
        return;
    }
    if (!previous.empty() && --clientConnectionOwners_.at(previous) == 0) {
        clientConnectionOwners_.erase(previous);
    }
    previous = connectionKey;
    ++clientConnectionOwners_[connectionKey];
}

Status UrmaManager::RemoveRemoteClient(const std::string &clientEntityId)
{
    std::shared_ptr<UrmaConnection> removedConnection;
    std::string remoteConnectionId;
    std::unique_lock<std::shared_timed_mutex> mapLock(remoteMapMutex_);

    {
        std::lock_guard<std::mutex> clientLock(clientIdMutex_);
        auto it = clientIdMapping_.find(clientEntityId);
        if (it == clientIdMapping_.end()) {
            RETURN_STATUS(K_NOT_FOUND, FormatString("Cannot find remote connection for client entity id: %s",
                                                    clientEntityId));
        }
        remoteConnectionId = it->second;
        clientIdMapping_.erase(it);
        if (--clientConnectionOwners_.at(remoteConnectionId) != 0) {
            return Status::OK();
        }
        clientConnectionOwners_.erase(remoteConnectionId);
    }
    LOG(INFO) << "Remove URMA resources for client " << clientEntityId << ", connection key " << remoteConnectionId;
    RETURN_IF_NOT_OK(RemoveRemoteResourcesLocked(remoteConnectionId, removedConnection));
    return Status::OK();
}

bool UrmaManager::HasRemoteClient(const std::string &clientEntityId)
{
    std::lock_guard<std::mutex> lock(clientIdMutex_);
    return clientIdMapping_.find(clientEntityId) != clientIdMapping_.end();
}

}  // namespace mooncake::fast_ub_transport
