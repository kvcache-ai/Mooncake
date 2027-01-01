// Copyright 2026 KVCache.AI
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

#include "tent/transport/ascend/ascend_direct_transport.h"
#include "tent/transport/ascend/hixl_engine.h"
#include "tent/transport/ascend/local_copy_engine.h"
#include "tent/transport/ascend/resource_config.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <exception>
#include <functional>
#include <limits>
#include <map>
#include <numeric>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <variant>

#include <pthread.h>

#include <acl/acl.h>
#include <glog/logging.h>

#include "tent/common/status.h"
#include "tent/common/utils/os.h"
#include "tent/platform/ascend.h"
#include "tent/runtime/slab.h"
#include "tent/thirdparty/nlohmann/json.h"
#include "ascend_affinity.h"
#include "ascend_device_index.h"
#ifdef TENT_HAS_ASCEND_ALLOCATOR
#include "ascend_allocator.h"
#endif

namespace mooncake {
namespace tent {

namespace {

constexpr int64_t kMillisToNano = 1000000;
constexpr int kMaxHixlInitAttempts = 4;
// Monotonic nanoseconds for queued-timeout/cache windows. CLOCK_REALTIME can
// jump, so ages must not be derived from getCurrentTimeInNano().
int64_t SteadyTimeInNano() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// Copy workers per engine: matches UbDmaCopyEngine's 8 shards (and covers
// LocalCopyEngine's 6 ACL streams) so both paths issue in parallel without
// serializing inside the pool.
constexpr size_t kCopyThreadsPerEngine = 8;
// Every task of a remote group shares one HIXL request, and HIXL serializes
// status queries per peer. Querying that request once per task would spend the
// poll loop inside GetTransferStatus instead of observing completion, so a
// group is queried at most once per window and its remaining tasks reuse the
// answer until the window expires. During the active transfer window
// (20 ms, matching Classic AsyncTransferExecutor::kQuerySpinWindowNs), use a
// tight 5 us window to minimize completion tail latency; back off to 100 us
// on long-running/stalled routes so idle polls do not hammer HIXL.
constexpr int64_t kFastGroupPollCacheNs = 5000;
constexpr int64_t kSlowGroupPollCacheNs = 100000;
constexpr int64_t kFastGroupPollWindowNs = 20000000;
// Local copy poll cache must stay >= UbDmaCopyEngine::Poll()'s throttle
// (500 ns fast / 2000 ns slow) so TENT never causes double-skipping against
// UBDMA's hardware poll window.
constexpr int64_t kFastLocalCopyPollCacheNs = 750;
constexpr int64_t kSlowLocalCopyPollCacheNs = 2500;
constexpr int64_t kFastLocalCopyPollWindowNs = 100000;
constexpr size_t kThreadPollCacheSlots = 8;
constexpr size_t kMaxScratchCapacity = 131072U;

template <typename T>
void BoundScratchVector(std::vector<T>& vec, size_t max_cap) {
    vec.clear();
    if (vec.capacity() > max_cap) {
        std::vector<T>().swap(vec);
    }
}

template <typename T>
struct ScratchVectorGuard {
    std::vector<T>& vec;
    ~ScratchVectorGuard() { BoundScratchVector(vec, kMaxScratchCapacity); }
};

struct ThreadPollCacheSlot {
    uint64_t transport_id = 0;
    size_t engine_idx = 0;
    void* handle = nullptr;
    int64_t last_poll_ns = 0;
    bool local_copy = false;
};

struct ThreadPollCache {
    std::array<ThreadPollCacheSlot, kThreadPollCacheSlots> slots{};
    size_t next_evict = 0;

    ThreadPollCacheSlot* find(uint64_t transport_id, size_t engine_idx,
                              void* handle, bool local_copy) {
        for (auto& slot : slots) {
            if (slot.handle == handle && slot.transport_id == transport_id &&
                slot.engine_idx == engine_idx &&
                slot.local_copy == local_copy) {
                return &slot;
            }
        }
        return nullptr;
    }

    void record(uint64_t transport_id, size_t engine_idx, void* handle,
                bool local_copy, int64_t poll_ns) {
        if (auto* existing =
                find(transport_id, engine_idx, handle, local_copy)) {
            existing->last_poll_ns = poll_ns;
            return;
        }
        auto& dst = slots[next_evict];
        next_evict = (next_evict + 1) % kThreadPollCacheSlots;
        dst.transport_id = transport_id;
        dst.engine_idx = engine_idx;
        dst.handle = handle;
        dst.last_poll_ns = poll_ns;
        dst.local_copy = local_copy;
    }

    void invalidate(uint64_t transport_id, size_t engine_idx, void* handle,
                    bool local_copy) {
        if (auto* existing =
                find(transport_id, engine_idx, handle, local_copy)) {
            existing->handle = nullptr;
            existing->last_poll_ns = 0;
        }
    }
};

// The poller walks every task of a group on the same thread, so remembering
// recent requests this thread queried lets sibling tasks (and interleaved
// multi-group batches) skip the group map and its lock entirely. Timestamps
// come from the monotonic clock, never CLOCK_REALTIME.
thread_local ThreadPollCache t_poll_cache;

// HixlTask's status, byte count and request handle are shared between a
// transfer worker and the poller, and HixlTask must stay movable for
// std::vector, so the fields keep their plain types and every access goes
// through these helpers. Never mix them with plain reads or writes. The status
// is an enum, which the _n forms of the builtins do not accept, so it uses the
// generic (type-agnostic) form of the same primitives.
TransferStatusEnum LoadTaskStatus(const HixlTask& task) {
    TransferStatusEnum status;
    __atomic_load(&task.status_word, &status, __ATOMIC_ACQUIRE);
    return status;
}

void StoreTaskStatus(HixlTask& task, TransferStatusEnum status) {
    __atomic_store(&task.status_word, &status, __ATOMIC_RELEASE);
}

size_t LoadTaskBytes(HixlTask& task) {
    return __atomic_load_n(&task.transferred_bytes, __ATOMIC_ACQUIRE);
}

void* LoadTaskHandle(const HixlTask& task) {
    return __atomic_load_n(&task.req_handle, __ATOMIC_ACQUIRE);
}

// One CPU set per engine: each NPU's own NUMA node when the process owns
// several NPUs, and the node of its only NPU otherwise. Empty means unpinned.
std::vector<std::vector<int>> EngineCpuSets(
    const std::vector<int32_t>& logic_device_ids) {
    const bool multi_device = logic_device_ids.size() > 1;
    AscendAffinityPlan plan = BuildAscendAffinityPlan(logic_device_ids);
    if (!multi_device) {
        return {plan.shared_cpus};
    }
    return std::move(plan.per_device_cpus);
}

// Allocation runs on the same per-engine transport pools that serve
// transfers, so its first touch follows the same NUMA plan as classic.
// Single-NPU processes publish the one shared pool; multi-NPU processes
// publish one runner per allocator device slot.
AllocationAffinityPools BuildAllocationPools(
    const std::vector<std::vector<int>>& engine_cpus,
    const std::vector<std::unique_ptr<AscendThreadPool>>& pools) {
    AllocationAffinityPools out;
    if (engine_cpus.size() <= 1) {
        if (!engine_cpus.empty() && !engine_cpus.front().empty() &&
            !pools.empty()) {
            out.shared = MakeAllocationRunner(pools.front().get());
        }
        return out;
    }
    out.per_device.reserve(pools.size());
    for (const auto& pool : pools) {
        out.per_device.push_back(MakeAllocationRunner(pool.get()));
    }
    return out;
}

bool IsHostMem(const std::string& location, void* addr) {
    if (location.rfind("cpu", 0) == 0) {
        return true;
    }
    if (location.rfind("npu", 0) == 0) {
        return false;
    }
    aclrtPtrAttributes attributes{};
    if (aclrtPointerGetAttributes(addr, &attributes) != ACL_SUCCESS) {
        LOG(ERROR) << "aclrtPointerGetAttributes failed, errmsg: "
                   << aclGetRecentErrMsg();
        return true;
    }
    // HIXL only needs MEM_DEVICE for device memory; everything else is
    // host-accessible. Do not test for ACL_MEM_LOCATION_TYPE_HOST: current CANN
    // marks that enum reserved and returns UNREGISTERED/MANAGED/HOST_NUMA for
    // real host buffers, which would otherwise be misregistered as device.
    return attributes.location.type != ACL_MEM_LOCATION_TYPE_DEVICE;
}

TransferStatusEnum FromHixlState(HixlXferState state) {
    switch (state) {
        case HixlXferState::Completed:
            return TransferStatusEnum::COMPLETED;
        case HixlXferState::Timeout:
            return TransferStatusEnum::TIMEOUT;
        case HixlXferState::Failed:
            return TransferStatusEnum::FAILED;
        case HixlXferState::Waiting:
        default:
            return TransferStatusEnum::PENDING;
    }
}

// TENT keeps HIXL AutoConnect sessions open for the lifetime of a peer and
// relies on HIXL 9.2.0 (f4bbabd6) accepting DeregisterMem while sessions to
// that peer are up. Check the HIXL/CANN package version before any engine is
// created: an older stack then fails with one clear message instead of HIXL
// errors during teardown.
//
// aclsysGetVersionStr takes a package directory name from
// <CANN>/share/info (hixl, runtime, hccl, ...). It replaces
// aclsysGetCANNVersion, which is deprecated since CANN 8.5.0 and scheduled for
// removal after 2026-12-30; the new function exists since the same release, so
// it is available on every CANN/HIXL version TENT supports.
Status CheckCannVersion() {
    auto ReadPackageVersion = [](const char* package) {
        char name[32] = {};
        snprintf(name, sizeof(name), "%s", package);
        char version[ACL_PKG_VERSION_MAX_SIZE] = {};
        if (aclsysGetVersionStr(name, version) != ACL_ERROR_NONE) {
            return std::string();
        }
        return std::string(version);
    };
    // HIXL is the package this transport actually depends on; runtime is a
    // fallback for installs that do not list hixl in share/info.
    std::string found = ReadPackageVersion("hixl");
    if (found.empty()) {
        found = ReadPackageVersion("runtime");
    }
    if (found.empty()) {
        // Without a readable version, keep the transport usable and only warn:
        // the HIXL teardown path may still be fine on a build whose version
        // query is unavailable.
        LOG(WARNING) << "TENT cannot read the HIXL/CANN version"
                     << "; TENT requires CANN/HIXL 9.2.0 or newer";
        return Status::OK();
    }
    int major = 0;
    int minor = 0;
    if (sscanf(found.c_str(), "%d.%d", &major, &minor) != 2) {
        LOG(WARNING) << "TENT cannot parse the HIXL/CANN version '" << found
                     << "'; TENT requires CANN/HIXL 9.2.0 or newer";
        return Status::OK();
    }
    if (major > 9 || (major == 9 && minor >= 2)) {
        return Status::OK();
    }
    return Status::InvalidArgument(
        "TENT Ascend transport requires CANN/HIXL 9.2.0 or newer, found " +
        found);
}

}  // namespace

AscendDirectTransport::AscendDirectTransport()
    : transport_id_([]() {
          static std::atomic<uint64_t> next_transport_id{1};
          return next_transport_id.fetch_add(1, std::memory_order_relaxed);
      }()) {}

AscendDirectTransport::~AscendDirectTransport() { (void)uninstall(); }

Status AscendDirectTransport::install(std::string& local_segment_name,
                                      std::shared_ptr<ControlService> metadata,
                                      std::shared_ptr<Topology> local_topology,
                                      std::shared_ptr<Config> conf) {
    if (installed_) {
        return Status::InvalidArgument(
            "AscendDirectTransport has been installed" LOC_MARK);
    }
    metadata_ = metadata;
    local_segment_name_ = local_segment_name;
    local_boot_id_ = mooncake::LocalHostBootId();
    local_host_ip_ = HostIpFromSegmentName(local_segment_name_);
    local_machine_id_.clear();
    if (metadata_) {
        auto local_desc = metadata_->segmentManager().getLocal();
        if (local_desc) {
            local_machine_id_ = local_desc->machine_id;
        }
    }
    local_topology_ = local_topology;
    conf_ = conf;
    options_ = LoadAscendDirectOptions(conf_);
    // Fabric memory (UBMem) uses HIXL for both remote and self-segment
    // transfers; disable shared-host local copy mapping when fabric is active
    // to match Classic TransferExecutorBase.
    use_shmem_ = !options_.use_fabric_mem && options_.use_shmem;
    // Latched with the allocator flags below. Default off; registration also
    // requires agent_mode and remote access.
    standalone_pairwise_ = options_.standalone_pairwise;
    auto cann_status = CheckCannVersion();
    if (!cann_status.ok()) {
        return cann_status;
    }
#ifdef TENT_HAS_ASCEND_ALLOCATOR
    // Fallback flags for consumers that load the allocator without a transfer
    // engine (tentpy): a process that links the engine registers a provider
    // reading globalConfig() live, which takes precedence over these.
    mooncake::ascend_allocator_set_runtime_flags(options_.agent_mode,
                                                 options_.use_fabric_mem);
#endif
    init_options_ = BuildHixlInitOptions(options_);
    transfer_timeout_ns_ =
        static_cast<int64_t>(options_.transfer_timeout_ms) * kMillisToNano;
    caps.dram_to_dram = true;
    caps.dram_to_gpu = true;
    caps.gpu_to_dram = true;
    caps.gpu_to_gpu = true;
    auto status = initEngines();
    if (!status.ok()) {
        finalizeEngines();
        return status;
    }
    dual_engine_ = options_.agent_mode && !standalone_pairwise_ &&
                   engines_.size() > 1 && IsAscendA5Soc();
    status = publishLocalEngines();
    if (!status.ok()) {
        finalizeEngines();
        return status;
    }
    {
        std::lock_guard<std::mutex> lock(sub_batch_pool_mutex_);
        sub_batch_pool_closed_ = false;
    }
    installed_ = true;
    LOG(INFO) << "Installed AscendDirectTransport engines=" << engines_.size()
              << " agent_mode=" << options_.agent_mode
              << " pairwise=" << standalone_pairwise_
              << " dual_engine=" << dual_engine_
              << " fabric_mem=" << options_.use_fabric_mem
              << " roce_mode=" << options_.roce_mode
              << " timeout_ms=" << options_.transfer_timeout_ms
              << " thread_pool_size=" << options_.thread_pool_size;
    return Status::OK();
}

Status AscendDirectTransport::initEngines() {
    // A failed install may be retried. Release any engines left by that
    // attempt before rebuilding the per-device set.
    finalizeEngines();
    aclrtContext saved = nullptr;
    if (aclrtGetCurrentContext(&saved) != ACL_ERROR_NONE) {
        return Status::InternalError(
            "Get device context failed, device may be not set." LOC_MARK);
    }

    std::vector<std::pair<int32_t, aclrtContext>> devices;
    if (options_.agent_mode) {
        uint32_t device_count = 0;
        if (aclrtGetDeviceCount(&device_count) != ACL_ERROR_NONE ||
            device_count == 0) {
            return Status::InternalError(
                "aclrtGetDeviceCount failed in agent mode" LOC_MARK);
        }
        for (uint32_t i = 0; i < device_count; ++i) {
            auto device_id = static_cast<int32_t>(i);
            if (aclrtSetDevice(device_id) != ACL_ERROR_NONE) {
                LOG(ERROR) << "aclrtSetDevice failed for device " << device_id
                           << ", errmsg: " << aclGetRecentErrMsg();
                (void)aclrtSetCurrentContext(saved);
                return Status::InternalError("aclrtSetDevice failed" LOC_MARK);
            }
            aclrtContext context = nullptr;
            if (aclrtGetCurrentContext(&context) != ACL_ERROR_NONE) {
                (void)aclrtSetCurrentContext(saved);
                return Status::InternalError(
                    "aclrtGetCurrentContext failed" LOC_MARK);
            }
            devices.emplace_back(device_id, context);
        }
        (void)aclrtSetCurrentContext(saved);
    } else {
        int32_t device_id = 0;
        if (aclrtGetDevice(&device_id) != ACL_ERROR_NONE) {
            return Status::InvalidArgument(
                "Get device id failed, device id may be not set." LOC_MARK);
        }
        devices.emplace_back(device_id, saved);
    }

    const auto host_ip = HostIpFromSegmentName(local_segment_name_);
    const size_t local_engine_count = devices.size();
    const bool isolate_init_thread = devices.size() > 1;
    for (const auto& [device_id, context] : devices) {
        std::vector<uint16_t> excluded_ports;
        std::unique_ptr<HixlEngine> engine;
        for (int attempt = 0; attempt < kMaxHixlInitAttempts; ++attempt) {
            auto port = FindHixlListenPort(options_.base_port, device_id,
                                           excluded_ports);
            if (port == 0) {
                return Status::InternalError(
                    "Find available port failed" LOC_MARK);
            }
            engine = std::make_unique<HixlEngine>();
            const auto name = MakeHixlEngineName(host_ip, port);
            auto init = init_options_;
            if (options_.roce_mode) {
                const auto roce_listen = HixlRoceListenPort(port);
                init = WithHixlListenPort(init_options_, roce_listen);
                LOG(INFO) << "HIXL engine " << name
                          << " roce listen_port=" << roce_listen;
            } else {
                LOG(INFO) << "HIXL engine " << name;
            }
            // In standalone multi-device mode, initialize each device's HIXL
            // engine on a fresh thread so HCOMM's thread-local hrtGetDevice()
            // cache (not refreshed for ENDPOINT_LOC_TYPE_HOST) binds to this
            // device instead of staying pinned to device 0.
            Status status = Status::OK();
            auto init_engine = [&]() {
                status = engine->initialize(name, context, device_id, init);
            };
            if (isolate_init_thread) {
                std::thread(init_engine).join();
            } else {
                init_engine();
            }
            if (status.ok()) {
                break;
            }
            engine->finalize();
            excluded_ports.push_back(port);
            if (attempt + 1 == kMaxHixlInitAttempts) {
                return status;
            }
            LOG(WARNING) << "HIXL initialization failed for " << name
                         << "; retrying with a different listen port";
        }
        auto local_copy = std::make_shared<LocalCopyEngine>(
            options_.completion_event_pool_capacity);
        auto copy_status = local_copy->initialize(engine->context(), device_id,
                                                  local_engine_count,
                                                  options_.transfer_timeout_ms);
        if (!copy_status.ok()) {
            engine->finalize();
            return copy_status;
        }
        engines_.push_back(std::move(engine));
        local_copies_.push_back(std::move(local_copy));
        local_copy_mutexes_.emplace_back();
    }
    std::vector<int32_t> logic_device_ids;
    logic_device_ids.reserve(engines_.size());
    for (const auto& engine : engines_) {
        logic_device_ids.push_back(engine->deviceId());
    }
    engine_physical_ids_.assign(engines_.size(), -1);
    for (size_t i = 0; i < engines_.size(); ++i) {
        int32_t physical = -1;
        if (aclrtGetPhyDevIdByLogicDevId(engines_[i]->deviceId(), &physical) ==
                ACL_ERROR_NONE &&
            physical >= 0) {
            engine_physical_ids_[i] = physical;
        }
    }
    const auto engine_cpus = EngineCpuSets(logic_device_ids);
    startPools(engine_cpus);
    PublishAllocationAffinityPools(
        this, BuildAllocationPools(engine_cpus, transfer_pools_));
    return Status::OK();
}

void AscendDirectTransport::startPools(
    const std::vector<std::vector<int>>& engine_cpus) {
    transfer_pools_.reserve(engines_.size());
    copy_pools_.reserve(engines_.size());
    for (size_t i = 0; i < engines_.size(); ++i) {
        std::vector<int> cpus;
        if (i < engine_cpus.size()) {
            cpus = engine_cpus[i];
        }
        const std::string index = std::to_string(i);
        transfer_pools_.push_back(std::make_unique<AscendThreadPool>(
            options_.thread_pool_size, "tw" + index + "-", cpus));
        copy_pools_.push_back(std::make_unique<AscendThreadPool>(
            kCopyThreadsPerEngine, "tc" + index + "-", cpus));
        AscendThreadPool* copy_pool = copy_pools_.back().get();
        local_copies_[i]->setTaskRunner(
            [copy_pool](std::function<void()> task) {
                // A stopped pool runs the task here, so a copy being issued
                // during teardown still gets every stream issued.
                if (!copy_pool->tryEnqueue(task)) {
                    task();
                }
            },
            kCopyThreadsPerEngine);
    }
}

void AscendDirectTransport::stopPools() {
    // Stopping drains each queue, so every group already handed to a transfer
    // worker reaches HIXL, or fails, before the engines go away.
    for (auto& pool : transfer_pools_) {
        if (pool) {
            pool->stop();
        }
    }
    transfer_pools_.clear();
    for (auto& local_copy : local_copies_) {
        if (local_copy) {
            local_copy->setTaskRunner(nullptr);
        }
    }
    for (auto& pool : copy_pools_) {
        if (pool) {
            pool->stop();
        }
    }
    copy_pools_.clear();
}

void AscendDirectTransport::pinHostMemoryForAddrLocked(void* addr,
                                                       size_t length,
                                                       void* acl_context) {
    if (addr == nullptr || length == 0) {
        return;
    }
    const uint64_t key = reinterpret_cast<uint64_t>(addr);
    if (addr_to_host_pins_.count(key) > 0) {
        return;
    }
    HostPinHandle pin;
    if (EnsureHostMemoryPinned(addr, length, acl_context, &pin) && pin.owned) {
        addr_to_host_pins_[key] = pin;
    }
}

void AscendDirectTransport::releaseHostPinLocked(uint64_t addr) {
    auto it = addr_to_host_pins_.find(addr);
    if (it != addr_to_host_pins_.end()) {
        ReleaseHostMemoryPin(it->second);
        addr_to_host_pins_.erase(it);
    }
}

void AscendDirectTransport::releaseAllHostPins() {
    std::unordered_map<uint64_t, HostPinHandle> pins;
    {
        std::lock_guard<std::mutex> lock(local_mem_mutex_);
        pins.swap(addr_to_host_pins_);
    }
    for (auto& [addr, pin] : pins) {
        ReleaseHostMemoryPin(pin);
    }
}

void AscendDirectTransport::finalizeEngines() {
    stopPools();
    ClearAllocationAffinityPools(this);
    // Local copy streams may still have ACL work queued, so tear them down
    // before dropping the HIXL engines and their contexts, and release host
    // pins only after all ACL streams and HIXL sessions are finalized.
    for (auto& local_copy : local_copies_) {
        if (local_copy) {
            local_copy->finalize();
        }
    }
    local_copies_.clear();
    local_copy_mutexes_.clear();
    for (auto& engine : engines_) {
        if (engine) {
            engine->finalize();
        }
    }
    engines_.clear();
    engine_physical_ids_.clear();
    releaseAllHostPins();
    {
        std::lock_guard<std::mutex> lock(local_mem_mutex_);
        local_mem_ranges_.clear();
        local_ranges_snapshot_.reset();
    }
    clearSubBatchPool();
}

void AscendDirectTransport::rebuildLocalRangesSnapshotLocked() {
    if (local_mem_ranges_.empty()) {
        local_ranges_snapshot_.reset();
        return;
    }
    auto snap = std::make_shared<std::vector<LocalRangeSnapshotEntry>>();
    snap->reserve(local_mem_ranges_.size());
    for (const auto& [addr, info] : local_mem_ranges_) {
        snap->push_back(
            LocalRangeSnapshotEntry{addr, info.length, info.is_host});
    }
    std::sort(snap->begin(), snap->end(),
              [](const LocalRangeSnapshotEntry& a,
                 const LocalRangeSnapshotEntry& b) { return a.addr < b.addr; });
    local_ranges_snapshot_ = std::move(snap);
}

std::shared_ptr<
    const std::vector<AscendDirectTransport::LocalRangeSnapshotEntry>>
AscendDirectTransport::localRangesSnapshot() const {
    std::lock_guard<std::mutex> lock(local_mem_mutex_);
    return local_ranges_snapshot_;
}

void AscendDirectTransport::clearSubBatchPool() {
    std::vector<HixlSubBatch*> pooled;
    {
        std::lock_guard<std::mutex> lock(sub_batch_pool_mutex_);
        sub_batch_pool_closed_ = true;
        pooled.swap(free_sub_batches_);
    }
    for (auto* hixl_batch : pooled) {
        Slab<HixlSubBatch>::Get().deallocate(hixl_batch);
    }
}

Status AscendDirectTransport::publishLocalEngines() {
    if (!metadata_) {
        return Status::InvalidArgument("metadata is null" LOC_MARK);
    }
    nlohmann::json names = nlohmann::json::array();
    for (const auto& engine : engines_) {
        names.push_back(engine->name());
    }
    nlohmann::json physical_ids = nlohmann::json::array();
    for (int32_t phy_id : engine_physical_ids_) {
        physical_ids.push_back(phy_id);
    }
    return metadata_->segmentManager().updateLocal(
        [&](SegmentDesc& segment) -> Status {
            if (!std::holds_alternative<MemorySegmentDesc>(segment.detail)) {
                segment.detail = MemorySegmentDesc{};
            }
            auto& detail = std::get<MemorySegmentDesc>(segment.detail);
            if (!names.empty()) {
                detail.device_attrs[kHixlNameAttr] =
                    names.front().get<std::string>();
            }
            detail.device_attrs[kHixlNamesAttr] = names.dump();
            if (!physical_ids.empty()) {
                detail.device_attrs[kHixlPhysicalIdsAttr] = physical_ids.dump();
            }
            if (!local_boot_id_.empty()) {
                detail.device_attrs[kHixlBootIdAttr] = local_boot_id_;
            }
            return Status::OK();
        });
}

size_t AscendDirectTransport::currentEngineIndex() const {
    if (engines_.size() <= 1) {
        return 0;
    }
    int32_t device_id = 0;
    if (aclrtGetDevice(&device_id) != ACL_ERROR_NONE) {
        return 0;
    }
    auto idx = static_cast<size_t>(device_id);
    if (idx >= engines_.size()) {
        return 0;
    }
    return idx;
}

Status AscendDirectTransport::uninstall() {
    (void)quiesce();
    finalizeEngines();
    {
        std::lock_guard<std::mutex> lock(req_mutex_);
        groups_.clear();
        route_groups_.clear();
    }
    inflight_.store(0, std::memory_order_release);
    inflight_cv_.notify_all();
    installed_ = false;
    local_boot_id_.clear();
    local_machine_id_.clear();
    local_host_ip_.clear();
    metadata_.reset();
    return Status::OK();
}

Status AscendDirectTransport::quiesce() {
    const auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(options_.transfer_timeout_ms);
    std::unique_lock<std::mutex> lock(inflight_mu_);
    while (inflight_.load(std::memory_order_acquire) > 0) {
        if (inflight_cv_.wait_until(lock, deadline) ==
            std::cv_status::timeout) {
            LOG(WARNING) << "AscendDirectTransport quiesce timed out with "
                         << inflight_.load() << " in-flight requests";
            break;
        }
    }
    return Status::OK();
}

Status AscendDirectTransport::allocateSubBatch(SubBatchRef& batch,
                                               size_t max_size) {
    HixlSubBatch* hixl_batch = nullptr;
    {
        std::lock_guard<std::mutex> lock(sub_batch_pool_mutex_);
        if (!free_sub_batches_.empty()) {
            hixl_batch = free_sub_batches_.back();
            free_sub_batches_.pop_back();
        }
    }
    if (!hixl_batch) {
        hixl_batch = Slab<HixlSubBatch>::Get().allocate();
        if (!hixl_batch) {
            return Status::InternalError("Unable to allocate HIXL sub-batch");
        }
    }
    hixl_batch->device_mask = ~0ULL;
    hixl_batch->qp_pool.clear();
    hixl_batch->progress_batch_id = 0;
    hixl_batch->notify_progress = nullptr;
    hixl_batch->task_list.clear();
    if (hixl_batch->task_list.capacity() < max_size) {
        hixl_batch->task_list.reserve(max_size);
    }
    hixl_batch->remote_names.clear();
    hixl_batch->remote_names.emplace_back();
    hixl_batch->max_size = max_size;
    hixl_batch->pending_submits.store(0, std::memory_order_relaxed);
    hixl_batch->active_groups.store(0, std::memory_order_relaxed);
    batch = hixl_batch;
    return Status::OK();
}

Status AscendDirectTransport::freeSubBatch(SubBatchRef& batch) {
    auto* hixl_batch = dynamic_cast<HixlSubBatch*>(batch);
    if (!hixl_batch) {
        return Status::InvalidArgument("Invalid HIXL sub-batch" LOC_MARK);
    }
    // A failed group is visible to the caller before its worker lets go of
    // the batch, so the batch cannot be recycled until that worker is done.
    while (hixl_batch->pending_submits.load(std::memory_order_acquire) > 0) {
        std::this_thread::yield();
    }
    // If any group in groups_ still points into hixl_batch->task_list (for
    // example during teardown or while finalizeGroupLocked is finishing its
    // loop), serialize on req_mutex_ and detach those task pointers before
    // recycling the sub-batch slab.
    if (hixl_batch->active_groups.load(std::memory_order_acquire) > 0) {
        std::lock_guard<std::mutex> lock(req_mutex_);
        for (auto& [key, group] : groups_) {
            (void)key;
            if (group.owner_batch == hixl_batch) {
                group.tasks.clear();
                group.owner_batch = nullptr;
                hixl_batch->active_groups.fetch_sub(1,
                                                    std::memory_order_acq_rel);
            }
        }
    }
    // Sub-batches are pooled, so their destructor need not run on free.
    const bool completed =
        options_.completion_event_pool_capacity &&
        !hixl_batch->completion_groups.empty() &&
        std::all_of(hixl_batch->task_list.begin(), hixl_batch->task_list.end(),
                    [](const auto& task) {
                        return LoadTaskStatus(task) ==
                               TransferStatusEnum::COMPLETED;
                    });
    for (auto& [owner, events] : hixl_batch->completion_groups) {
        owner->releaseEvents(events, completed);
    }
    hixl_batch->completion_groups.clear();
    hixl_batch->task_list.clear();
    hixl_batch->remote_names.clear();
    hixl_batch->notify_progress = nullptr;
    hixl_batch->progress_batch_id = 0;
    bool recycled = false;
    if (hixl_batch->task_list.capacity() <= kMaxRecycledSubBatchCapacity) {
        std::lock_guard<std::mutex> lock(sub_batch_pool_mutex_);
        if (!sub_batch_pool_closed_ &&
            free_sub_batches_.size() < kMaxRecycledSubBatches) {
            free_sub_batches_.push_back(hixl_batch);
            recycled = true;
        }
    }
    if (!recycled) {
        Slab<HixlSubBatch>::Get().deallocate(hixl_batch);
    }
    batch = nullptr;
    return Status::OK();
}

bool AscendDirectTransport::isSameHostSegment(
    const SegmentDesc& desc, const HixlNameResolver& resolver) const {
    const std::string remote_boot_id =
        !resolver.BootId().empty()
            ? resolver.BootId()
            : mooncake::ExtractBootIdFromMachineId(desc.machine_id);
    const std::string local_boot_id =
        !local_boot_id_.empty()
            ? local_boot_id_
            : mooncake::ExtractBootIdFromMachineId(local_machine_id_);
    const std::string remote_host_ip =
        resolver.NameCount() > 0 ? HostIpFromSegmentName(resolver.NameAt(0))
                                 : HostIpFromSegmentName(desc.name);
    return mooncake::IsSamePhysicalHost(local_boot_id, remote_boot_id,
                                        local_host_ip_, remote_host_ip);
}

const std::string& AscendDirectTransport::selectRemoteHixl(
    const HixlNameResolver& resolver, uint64_t dest_addr, size_t length,
    size_t local_engine_idx, std::vector<size_t>& candidate_scratch,
    bool same_host) const {
    static const std::string kEmpty;
    resolver.CoveringNameIndices(dest_addr, length, candidate_scratch);
    if (candidate_scratch.empty()) {
        return resolver.Resolve(dest_addr);
    }
    if (candidate_scratch.size() == 1) {
        return resolver.NameAt(candidate_scratch.front());
    }
    if (local_engine_idx >= engine_physical_ids_.size()) {
        LOG(ERROR) << "Physical device id unavailable for multi-engine route";
        return kEmpty;
    }
    const int32_t physical_id = engine_physical_ids_[local_engine_idx];
    if (physical_id < 0) {
        LOG(ERROR) << "Physical device id unavailable for multi-engine route";
        return kEmpty;
    }
    const bool prefer_primary = candidate_scratch.size() == 2 &&
                                candidate_scratch.size() < resolver.NameCount();
    if (!prefer_primary) {
        std::sort(candidate_scratch.begin(), candidate_scratch.end());
    }
    const auto selected = mooncake::SelectRemoteCandidateIndex(
        candidate_scratch, static_cast<uint32_t>(physical_id),
        [&](size_t endpoint_idx) {
            return resolver.PhysicalIdAt(endpoint_idx);
        },
        prefer_primary, same_host);
    if (!selected) {
        return kEmpty;
    }
    const std::string& remote = resolver.NameAt(*selected);
    VLOG(1) << "ACL multi-engine route physical=" << physical_id
            << " same_host=" << same_host << " S=" << candidate_scratch.size()
            << " selected_idx=" << *selected << " endpoint=" << remote;
    return remote;
}

Status AscendDirectTransport::resolveRequestWithSegment(
    const Request& request, PreparedRequest& prepared, SegmentDesc* desc,
    size_t local_engine_idx, HixlNameResolver& resolver,
    bool& resolver_initialized, bool& same_host,
    std::vector<size_t>& candidate_scratch, SegmentResolveCache& cache) const {
    if (desc == nullptr) {
        return Status::InvalidArgument("Cannot find target segment" LOC_MARK);
    }
    if (!std::holds_alternative<MemorySegmentDesc>(desc->detail)) {
        return Status::InvalidArgument(
            "Target is not a memory segment" LOC_MARK);
    }
    const auto& memory = std::get<MemorySegmentDesc>(desc->detail);
    prepared.request = request;
    prepared.local_engine_idx = local_engine_idx;
    // A peer host segment allocated from a shared memfd can be mapped here, so
    // the copy becomes same-process and the ACL local copy engine can perform
    // it (H2D/D2H/H2H chosen by the copy engine), skipping HIXL entirely.
    // Anything else (no handle, another machine, stale handle, range escaping
    // the buffer) stays on the HIXL path below.
    void* local_addr = nullptr;
    if (use_shmem_) {
        if (cache.shm_local_base != nullptr &&
            cache.shm_local_engine_idx == local_engine_idx &&
            request.length > 0 && request.target_offset >= cache.shm_buf_addr &&
            request.target_offset - cache.shm_buf_addr <=
                cache.shm_buf_length &&
            request.length <= cache.shm_buf_length - (request.target_offset -
                                                      cache.shm_buf_addr)) {
            prepared.shm_local = true;
            prepared.mapped_remote_addr =
                static_cast<char*>(cache.shm_local_base) +
                (request.target_offset - cache.shm_buf_addr);
        } else {
            void* acl_ctx =
                local_engine_idx < engines_.size() && engines_[local_engine_idx]
                    ? engines_[local_engine_idx]->context()
                    : nullptr;
            uint64_t mapped_buf_addr = 0;
            uint64_t mapped_buf_len = 0;
            void* mapped_region_base = nullptr;
            if (shared_host_mapper_.Translate(
                    *desc, request.target_offset, request.length, &local_addr,
                    acl_ctx, &mapped_buf_addr, &mapped_buf_len,
                    &mapped_region_base)) {
                prepared.shm_local = true;
                prepared.mapped_remote_addr = local_addr;
                cache.shm_local_engine_idx = local_engine_idx;
                cache.shm_buf_addr = mapped_buf_addr;
                cache.shm_buf_length = mapped_buf_len;
                cache.shm_local_base = mapped_region_base;
            }
        }
    }
    if (!prepared.shm_local && VLOG_IS_ON(1)) {
        size_t shm_buffers = 0;
        for (const auto& buffer : memory.buffers) {
            if (!buffer.shm_path.empty()) {
                ++shm_buffers;
            }
        }
        VLOG(1) << "TENT local-copy miss target_segment=" << request.target_id
                << " dest=" << request.target_offset
                << " len=" << request.length
                << " buffers=" << memory.buffers.size()
                << " shm_buffers=" << shm_buffers
                << " opcode=" << static_cast<int>(request.opcode);
    }
    // Only the HIXL route needs a remote engine name. Resolving it for a
    // mapped SHMEM request parses the segment's hixl_names JSON for every
    // request, which dominates the page-granular local-copy workload.
    if (!prepared.shm_local) {
        if (!resolver_initialized) {
            resolver_initialized = true;
            resolver = HixlNameResolver(memory);
            same_host = isSameHostSegment(*desc, resolver);
        }
        auto covers = [](const BufferDesc& buf, uint64_t off, size_t len) {
            if (len == 0) {
                return off >= buf.addr && off - buf.addr < buf.length;
            }
            return off >= buf.addr && off - buf.addr <= buf.length &&
                   len <= buf.length - (off - buf.addr);
        };
        const BufferDesc* matched_buf = nullptr;
        if (cache.last_remote_buf_idx < memory.buffers.size() &&
            covers(memory.buffers[cache.last_remote_buf_idx],
                   request.target_offset, request.length)) {
            matched_buf = &memory.buffers[cache.last_remote_buf_idx];
        } else {
            for (size_t i = 0; i < memory.buffers.size(); ++i) {
                if (covers(memory.buffers[i], request.target_offset,
                           request.length)) {
                    cache.last_remote_buf_idx = i;
                    matched_buf = &memory.buffers[i];
                    break;
                }
            }
        }
        if (matched_buf != nullptr) {
            prepared.remote_buf_addr = matched_buf->addr;
            prepared.remote_buf_end = matched_buf->addr + matched_buf->length;
        }
        const std::string* remote_ptr = nullptr;
        if (cache.route_remote_hixl != nullptr &&
            cache.route_local_engine_idx == prepared.local_engine_idx &&
            request.length > 0 && resolver.HasUniformRanges() &&
            request.target_offset >= cache.route_buf_addr &&
            request.target_offset - cache.route_buf_addr <=
                cache.route_buf_length &&
            request.length <= cache.route_buf_length - (request.target_offset -
                                                        cache.route_buf_addr)) {
            remote_ptr = cache.route_remote_hixl;
        } else {
            const std::string& remote = selectRemoteHixl(
                resolver, request.target_offset, request.length,
                prepared.local_engine_idx, candidate_scratch, same_host);
            if (remote.empty()) {
                return Status::InvalidArgument(
                    "Missing remote hixl_name" LOC_MARK);
            }
            remote_ptr = &remote;
            if (matched_buf != nullptr && resolver.HasUniformRanges()) {
                cache.route_local_engine_idx = prepared.local_engine_idx;
                cache.route_buf_addr = matched_buf->addr;
                cache.route_buf_length = matched_buf->length;
                cache.route_remote_hixl = remote_ptr;
            }
        }
        prepared.remote_hixl = remote_ptr;
        if (request.target_id != LOCAL_SEGMENT_ID &&
            prepared.local_engine_idx < engines_.size() &&
            engines_[prepared.local_engine_idx] &&
            *remote_ptr == engines_[prepared.local_engine_idx]->name()) {
            LOG(WARNING) << "Remote segment id=" << request.target_id
                         << " resolved to local HIXL name " << *remote_ptr;
        }
    }
    return Status::OK();
}

Status AscendDirectTransport::submitTransferTasks(
    SubBatchRef batch, const std::vector<Request>& request_list) {
    auto* hixl_batch = dynamic_cast<HixlSubBatch*>(batch);
    if (!hixl_batch) {
        return Status::InvalidArgument("Invalid HIXL sub-batch" LOC_MARK);
    }
    if (request_list.size() + hixl_batch->task_list.size() >
        hixl_batch->max_size) {
        return Status::TooManyRequests("Exceed batch capacity" LOC_MARK);
    }

    // Resolve the calling thread's local engine once per batch instead of
    // querying aclrtGetDevice() on every request.
    const size_t local_engine_idx = currentEngineIndex();

    // Pin and HIXL name resolver per target segment: a page-granular batch
    // holds thousands of requests for the same target, and parsing that
    // segment's hixl_names JSON per request dominated submission. Constructing
    // HixlNameResolver lazily skips JSON parsing entirely on pure SHMEM
    // batches.
    struct SegmentPin {
        SegmentDescRef desc;
        HixlNameResolver hixl_names;
        bool resolver_initialized = false;
        bool same_host = true;
        SegmentResolveCache cache;
    };
    std::unordered_map<SegmentID, SegmentPin> segment_pins;
    SegmentID last_seg_id = 0;
    SegmentPin* last_pin = nullptr;
    std::vector<size_t> candidate_scratch;
    thread_local std::vector<PreparedRequest> t_prepared_scratch;
    ScratchVectorGuard<PreparedRequest> prepared_guard{t_prepared_scratch};
    t_prepared_scratch.clear();
    if (t_prepared_scratch.capacity() < request_list.size()) {
        t_prepared_scratch.reserve(request_list.size());
    }
    for (const auto& request : request_list) {
        SegmentPin* pin_ptr = nullptr;
        if (last_pin != nullptr && request.target_id == last_seg_id) {
            pin_ptr = last_pin;
        } else {
            auto pin_it = segment_pins.find(request.target_id);
            if (pin_it == segment_pins.end()) {
                SegmentDescRef pin;
                SegmentDesc* desc = nullptr;
                auto status = metadata_->segmentManager().withCachedSegment(
                    request.target_id, pin, [&](SegmentDesc* cached) {
                        desc = cached;
                        return Status::OK();
                    });
                if (!status.ok() || desc == nullptr) {
                    return Status::InvalidArgument(
                        "Cannot find target segment" LOC_MARK);
                }
                SegmentPin entry{std::move(pin), {}, false, true, {}};
                pin_it =
                    segment_pins.emplace(request.target_id, std::move(entry))
                        .first;
            }
            pin_ptr = &pin_it->second;
            last_seg_id = request.target_id;
            last_pin = pin_ptr;
        }
        PreparedRequest item;
        CHECK_STATUS(resolveRequestWithSegment(
            request, item, pin_ptr->desc.get(), local_engine_idx,
            pin_ptr->hixl_names, pin_ptr->resolver_initialized,
            pin_ptr->same_host, candidate_scratch, pin_ptr->cache));
        t_prepared_scratch.push_back(item);
    }

    const size_t start = hixl_batch->task_list.size();
    hixl_batch->task_list.resize(start + t_prepared_scratch.size());
    // Stamped on the submitting thread with the same clock the timeout checks
    // use, so a task that never reaches a transfer worker (the pool is busy)
    // still times out instead of reporting PENDING forever.
    const int64_t accepted_time_ns = SteadyTimeInNano();
    using GroupKey = std::pair<size_t, std::pair<uint32_t, bool>>;
    std::map<GroupKey, std::vector<HixlTask*>> groups;
    std::map<std::pair<size_t, bool>, std::vector<HixlTask*>> mapped_groups;
    size_t last_group_engine = 0;
    const std::string* last_group_remote = nullptr;
    uint32_t last_group_remote_idx = 0;
    bool last_group_write = false;
    std::vector<HixlTask*>* last_group_vec = nullptr;
    size_t last_mapped_engine = 0;
    bool last_mapped_write = false;
    std::vector<HixlTask*>* last_mapped_vec = nullptr;
    const TransferStatusEnum init_pending = TransferStatusEnum::PENDING;
    for (size_t i = 0; i < t_prepared_scratch.size(); ++i) {
        auto& task = hixl_batch->task_list[start + i];
        task.request = t_prepared_scratch[i].request;
        __atomic_store(&task.status_word, &init_pending, __ATOMIC_RELAXED);
        __atomic_store_n(&task.transferred_bytes, 0, __ATOMIC_RELAXED);
        __atomic_store_n(&task.req_handle, nullptr, __ATOMIC_RELAXED);
        task.accepted_time_ns = accepted_time_ns;
        task.start_time_ns = 0;
        task.local_engine_idx = t_prepared_scratch[i].local_engine_idx;
        task.local_copy = false;
        task.submission_claimed = false;
        task.mapped_remote_addr = t_prepared_scratch[i].mapped_remote_addr;
        task.remote_buf_addr = t_prepared_scratch[i].remote_buf_addr;
        task.remote_buf_end = t_prepared_scratch[i].remote_buf_end;
        const bool write = task.request.opcode == Request::WRITE;
        if (t_prepared_scratch[i].shm_local) {
            task.remote_hixl_idx = 0;
            if (last_mapped_vec != nullptr &&
                task.local_engine_idx == last_mapped_engine &&
                write == last_mapped_write) {
                last_mapped_vec->push_back(&task);
            } else {
                auto& vec = mapped_groups[{task.local_engine_idx, write}];
                if (vec.empty() && mapped_groups.size() == 1) {
                    vec.reserve(t_prepared_scratch.size());
                }
                vec.push_back(&task);
                last_mapped_engine = task.local_engine_idx;
                last_mapped_write = write;
                last_mapped_vec = &vec;
            }
            continue;
        }
        if (last_group_vec != nullptr &&
            task.local_engine_idx == last_group_engine &&
            t_prepared_scratch[i].remote_hixl == last_group_remote &&
            write == last_group_write) {
            task.remote_hixl_idx = last_group_remote_idx;
            last_group_vec->push_back(&task);
        } else {
            const uint32_t remote_idx =
                t_prepared_scratch[i].remote_hixl != nullptr
                    ? hixl_batch->internRemoteName(
                          *t_prepared_scratch[i].remote_hixl)
                    : 0;
            task.remote_hixl_idx = remote_idx;
            auto& vec = groups[{task.local_engine_idx, {remote_idx, write}}];
            if (vec.empty() && groups.size() == 1) {
                vec.reserve(t_prepared_scratch.size());
            }
            vec.push_back(&task);
            last_group_engine = task.local_engine_idx;
            last_group_remote = t_prepared_scratch[i].remote_hixl;
            last_group_remote_idx = remote_idx;
            last_group_write = write;
            last_group_vec = &vec;
        }
    }
    // Remote groups go to the transfer workers first, so groups bound for
    // different peers reach HIXL together instead of one after another, and
    // none of them waits behind a local copy issued here.
    for (auto& [key, tasks] : groups) {
        const std::string& remote_name =
            hixl_batch->remoteName(key.second.first);
        if (!isLocalRoute(key.first, remote_name)) {
            startGroup(hixl_batch, remote_name, key.first, key.second.second,
                       std::move(tasks));
        }
    }
    for (auto& [key, tasks] : mapped_groups) {
        startLocalCopy(hixl_batch, key.first, key.second, std::move(tasks),
                       /*use_mapped_remote=*/true);
    }
    for (auto& [key, tasks] : groups) {
        const std::string& remote_name =
            hixl_batch->remoteName(key.second.first);
        if (isLocalRoute(key.first, remote_name)) {
            startLocalCopy(hixl_batch, key.first, key.second.second,
                           std::move(tasks));
        }
    }
    return Status::OK();
}

namespace {

Status collectAscendWaitEvents(
    Transport::SubBatchRef batch,
    const std::vector<std::unique_ptr<HixlEngine>>& engines,
    const std::vector<std::shared_ptr<LocalCopyEngine>>& copies,
    std::vector<aclrtEvent>* out_events) {
    const auto* sub = dynamic_cast<const HixlSubBatch*>(batch);
    if (!sub || sub->task_list.empty()) {
        return Status::InvalidArgument(
            "Invalid or empty Ascend sub-batch" LOC_MARK);
    }
    int32_t device = -1;
    if (aclrtGetDevice(&device) != ACL_ERROR_NONE) {
        return Status::InvalidArgument(
            "Cannot query current Ascend device" LOC_MARK);
    }
    std::vector<bool> seen(sub->completion_groups.size());
    for (const auto& task : sub->task_list) {
        const auto status = LoadTaskStatus(task);
        if (status == TransferStatusEnum::COMPLETED) continue;
        if (status != TransferStatusEnum::PENDING) {
            return Status::InternalError(
                "Ascend task is not waitable" LOC_MARK);
        }
        if (task.completion_group == HixlTask::kNoCompletionGroup) {
            if (LoadTaskHandle(task) && task.local_copy && task.batch_size == 0)
                return Status::InternalError(
                    "Local copy publication failed" LOC_MARK);
            return Status::NotImplemented(
                "Pending transfer has no native ACL completion event" LOC_MARK);
        }
        const auto idx = task.local_engine_idx;
        const auto group = task.completion_group;
        if (group >= seen.size() || idx >= copies.size() ||
            idx >= engines.size() ||
            sub->completion_groups[group].events.empty() ||
            sub->completion_groups[group].owner != copies[idx]) {
            return Status::InternalError(
                "Invalid ACL completion group" LOC_MARK);
        }
        if (seen[group]) continue;
        seen[group] = true;
        const auto& events = sub->completion_groups[group].events;
        if (!copies[idx]->aclWaitAllowed())
            return Status::InternalError("ACL copy recovery failed" LOC_MARK);
        if (engines[idx]->deviceId() != device)
            return Status::InvalidArgument("Different Ascend device" LOC_MARK);
        if (out_events) {
            out_events->insert(out_events->end(), events.begin(), events.end());
        } else if (std::find(events.begin(), events.end(), nullptr) !=
                   events.end()) {
            return Status::InternalError("Null ACL completion event" LOC_MARK);
        }
    }
    return Status::OK();
}

}  // namespace

Status AscendDirectTransport::validateSubBatchStreamWait(SubBatchRef batch,
                                                         void* stream) const {
    CHECK_STATUS(
        collectAscendWaitEvents(batch, engines_, local_copies_, nullptr));
    return validateAclStreamForWait(static_cast<aclrtStream>(stream));
}

Status AscendDirectTransport::waitSubBatchOnStream(SubBatchRef batch,
                                                   void* stream) {
    const auto* sub = dynamic_cast<const HixlSubBatch*>(batch);
    if (!sub || sub->completion_groups.empty())
        return validateSubBatchStreamWait(batch, stream);
    const auto pending = std::find_if(
        sub->task_list.begin(), sub->task_list.end(), [](const auto& task) {
            return task.completion_group != HixlTask::kNoCompletionGroup &&
                   LoadTaskStatus(task) == TransferStatusEnum::PENDING;
        });
    if (pending == sub->task_list.end())
        return validateSubBatchStreamWait(batch, stream);
    const auto idx = pending->local_engine_idx;
    if (idx >= local_copy_mutexes_.size())
        return Status::InvalidArgument("Invalid Ascend device" LOC_MARK);
    std::lock_guard<std::mutex> wait(local_copy_mutexes_[idx]);
    std::vector<aclrtEvent> events;
    CHECK_STATUS(
        collectAscendWaitEvents(batch, engines_, local_copies_, &events));
    return enqueueStreamWaitOnEvents(static_cast<aclrtStream>(stream),
                                     events.data(), events.size());
}

bool AscendDirectTransport::isLocalRoute(size_t engine_idx,
                                         const std::string& remote_hixl) const {
    if (options_.use_fabric_mem) {
        return false;
    }
    return engine_idx < engines_.size() && engines_[engine_idx] &&
           remote_hixl == engines_[engine_idx]->name();
}

void AscendDirectTransport::startGroup(HixlSubBatch* batch,
                                       const std::string& remote_hixl,
                                       size_t local_engine_idx, bool write,
                                       std::vector<HixlTask*> tasks) {
    // A task the poller already timed out while it was queued keeps TIMEOUT;
    // only the ones still waiting for a worker are failed here.
    auto fail_all = [&]() {
        for (auto* task : tasks) {
            if (LoadTaskStatus(*task) == TransferStatusEnum::PENDING) {
                StoreTaskStatus(*task, TransferStatusEnum::FAILED);
            }
        }
    };
    if (local_engine_idx >= engines_.size() || !engines_[local_engine_idx]) {
        fail_all();
        return;
    }

    // The reservation stays on the caller: quiesce() counts a group from the
    // moment it is queued, so teardown does not miss work that the pool has not
    // picked up yet.
    {
        std::lock_guard<std::mutex> lock(inflight_mu_);
        inflight_.fetch_add(1, std::memory_order_acq_rel);
    }

    batch->pending_submits.fetch_add(1, std::memory_order_relaxed);
    std::function<void()> issue = [this, batch, remote_hixl, local_engine_idx,
                                   write, tasks = std::move(tasks)]() {
        // A worker task must never let an exception escape (std::terminate),
        // and a failed submission must still mark the tasks and return the
        // group reservation exactly once.
        bool submitted = false;
        try {
            issueGroup(batch, remote_hixl, local_engine_idx, write, tasks);
            submitted = true;
        } catch (const std::exception& e) {
            LOG(ERROR) << "AscendDirectTransport: submitting a group threw: "
                       << e.what();
        } catch (...) {
            LOG(ERROR)
                << "AscendDirectTransport: submitting a group threw an unknown "
                   "exception";
        }
        if (!submitted) {
            abandonGroup(tasks);
        }
        // Last touch of the batch: freeSubBatch may recycle it right after.
        batch->pending_submits.fetch_sub(1, std::memory_order_release);
    };
    AscendThreadPool* pool = local_engine_idx < transfer_pools_.size()
                                 ? transfer_pools_[local_engine_idx].get()
                                 : nullptr;
    if (pool == nullptr || !pool->tryEnqueue(issue)) {
        issue();
    }
}

void AscendDirectTransport::issueGroup(HixlSubBatch* batch,
                                       const std::string& remote_hixl,
                                       size_t local_engine_idx, bool write,
                                       const std::vector<HixlTask*>& tasks) {
    // Only tasks that are still queued are handed to HIXL. The poller cancels a
    // queued task under req_mutex_, and this claim runs under the same mutex,
    // so a task is either cancelled before the claim or part of the request.
    // The claim also keeps the timeout from cancelling the task while HIXL is
    // accepting the group: op_descs and the final request cover exactly the
    // claimed tasks, so a claimed task must not be reported terminal before its
    // handle is published (otherwise the caller could reuse a buffer HIXL is
    // already writing). A claimed task therefore stays PENDING until the group
    // handle is published below, which always tracks the request.
    std::vector<HixlTask*> active;
    active.reserve(tasks.size());
    {
        std::lock_guard<std::mutex> lock(req_mutex_);
        for (auto* task : tasks) {
            if (LoadTaskStatus(*task) == TransferStatusEnum::PENDING) {
                task->submission_claimed = true;
                active.push_back(task);
            }
        }
    }
    if (active.empty()) {
        // Every task was cancelled while it was queued. Nothing is sent to HIXL
        // and the reservation startGroup made is returned here.
        releaseInflight();
        return;
    }

    // Snapshot local registered buffers once per group via CoW snapshot so
    // adjacent coalescing never merges across two distinct RegisterMem / MR
    // boundaries without copying the map per batch.
    const auto local_ranges_snap = localRangesSnapshot();
    auto covers_local = [](uint64_t base, uint64_t length, uint64_t addr,
                           size_t len) {
        return addr >= base && addr - base <= length &&
               len <= length - (addr - base);
    };
    auto find_local_range = [&](uint64_t addr, size_t len,
                                size_t& hint) -> size_t {
        if (!local_ranges_snap || local_ranges_snap->empty()) {
            return 0;
        }
        const auto& local_ranges = *local_ranges_snap;
        if (hint < local_ranges.size() &&
            covers_local(local_ranges[hint].addr, local_ranges[hint].length,
                         addr, len)) {
            return hint;
        }
        for (size_t i = 0; i < local_ranges.size(); ++i) {
            if (covers_local(local_ranges[i].addr, local_ranges[i].length, addr,
                             len)) {
                hint = i;
                return i;
            }
        }
        return std::numeric_limits<size_t>::max();
    };

    const bool check_local = local_ranges_snap && !local_ranges_snap->empty();
    size_t local_hint = 0;
    size_t prev_local_range = std::numeric_limits<size_t>::max();
    uint64_t prev_remote_buf_addr = 0;
    uint64_t prev_remote_buf_end = 0;

    thread_local std::vector<HixlOpDesc> t_issue_op_descs;
    ScratchVectorGuard<HixlOpDesc> op_descs_guard{t_issue_op_descs};
    t_issue_op_descs.clear();
    if (t_issue_op_descs.capacity() < active.size()) {
        t_issue_op_descs.reserve(active.size());
    }
    auto& op_descs = t_issue_op_descs;
    for (auto* task : active) {
        const uint64_t local_addr =
            reinterpret_cast<uintptr_t>(task->request.source);
        const uint64_t remote_addr = task->request.target_offset;
        const size_t len = task->request.length;
        const size_t cur_local_range =
            check_local ? find_local_range(local_addr, len, local_hint) : 0;
        // Disallow coalescing across distinct registered MR boundaries (or
        // between a registered MR and an unregistered buffer), while still
        // allowing adjacent slices within the same unregistered region (e.g.,
        // fabric_mem unregistered device tensors when host segments are
        // registered in local_ranges).
        const bool same_local_mr =
            !check_local || cur_local_range == prev_local_range;
        const bool same_remote_mr =
            (task->remote_buf_end == 0 && prev_remote_buf_end == 0) ||
            (task->remote_buf_end > 0 &&
             task->remote_buf_addr == prev_remote_buf_addr &&
             task->remote_buf_end == prev_remote_buf_end);
        if (!op_descs.empty() && len > 0 && same_local_mr && same_remote_mr) {
            auto& prev = op_descs.back();
            if (prev.len <= std::numeric_limits<size_t>::max() - len &&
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
        op_descs.push_back(HixlOpDesc{local_addr, remote_addr, len});
        prev_local_range = cur_local_range;
        prev_remote_buf_addr = task->remote_buf_addr;
        prev_remote_buf_end = task->remote_buf_end;
    }
    void* req = nullptr;
    auto status = engines_[local_engine_idx]->transferAsync(remote_hixl, write,
                                                            op_descs, req);
    if (!status.ok() || req == nullptr) {
        releaseInflight();
        // AutoConnect already tore down the failed route inside HIXL.
        for (auto* task : active) {
            StoreTaskStatus(*task, TransferStatusEnum::FAILED);
        }
        return;
    }

    const auto now = SteadyTimeInNano();
    bool tracked = false;
    try {
        GroupState group;
        group.status = TransferStatusEnum::PENDING;
        group.engine_idx = local_engine_idx;
        group.remote = remote_hixl;
        group.counted = true;
        group.owner_batch = batch;
        {
            std::lock_guard<std::mutex> lock(req_mutex_);
            // Every task in active was claimed under this mutex above, and the
            // queued-task timeout skips claimed tasks, so none of them can turn
            // terminal while HIXL was accepting the group. They are counted and
            // published as a whole request.
            std::vector<HixlTask*> published;
            published.reserve(active.size());
            for (auto* task : active) {
                if (LoadTaskStatus(*task) == TransferStatusEnum::PENDING) {
                    published.push_back(task);
                }
            }
            if (!published.empty()) {
                const size_t batch_count = active.size();
                for (auto* task : published) {
                    task->batch_size = batch_count;
                    // The group deadline starts when the submitter accepted the
                    // request, not when HIXL accepted the group: a slow
                    // submission must not restart the transfer timeout budget.
                    task->start_time_ns = task->accepted_time_ns > 0
                                              ? task->accepted_time_ns
                                              : now;
                    task->local_copy = false;
                    task->local_engine_idx = local_engine_idx;
                }
                group.tasks = std::move(published);
                const std::pair<size_t, std::string> route_key{local_engine_idx,
                                                               remote_hixl};
                auto& route = route_groups_[route_key];
                bool pushed_route = false;
                bool inserted = false;
                decltype(groups_)::iterator inserted_it;
                auto undo_route = [&]() {
                    if (pushed_route && !route.empty()) {
                        route.pop_back();
                    }
                    if (route.empty()) {
                        route_groups_.erase(route_key);
                    }
                };
                try {
                    route.push_back(req);
                    pushed_route = true;
                    const GroupKey group_key{req, local_engine_idx,
                                             /*local_copy=*/false};
                    std::tie(inserted_it, inserted) =
                        groups_.emplace(group_key, std::move(group));
                    if (!inserted) {
                        undo_route();
                    }
                } catch (...) {
                    undo_route();
                    throw;
                }
                if (inserted) {
                    if (batch != nullptr) {
                        batch->active_groups.fetch_add(
                            1, std::memory_order_acq_rel);
                    }
                    // Publish all task handles with one release fence instead
                    // of a per-task STLR barrier.
                    std::atomic_thread_fence(std::memory_order_release);
                    for (auto* task : inserted_it->second.tasks) {
                        __atomic_store_n(&task->req_handle, req,
                                         __ATOMIC_RELAXED);
                    }
                    tracked = true;
                }
            }
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "AscendDirectTransport: tracking HIXL request " << req
                   << " threw: " << e.what();
        tracked = false;
    } catch (...) {
        LOG(ERROR) << "AscendDirectTransport: tracking HIXL request " << req
                   << " threw an unknown exception";
        tracked = false;
    }
    if (!tracked) {
        // The HIXL request was accepted but could not be tracked (e.g., OOM
        // during bookkeeping or duplicate handle). Disconnect is the only way
        // to abort it (HIXL has no cancel API), and it must run before tasks
        // turn terminal or the inflight reservation is released so callers
        // cannot reuse buffers while device DMA is still active.
        LOG(ERROR) << "AscendDirectTransport: HIXL accepted a group for "
                   << remote_hixl << " but tracking failed";
        if (local_engine_idx < engines_.size() && engines_[local_engine_idx]) {
            (void)engines_[local_engine_idx]->disconnectOnTimeout(
                remote_hixl, kAscendTimeoutDisconnectMs);
        }
        for (auto* task : active) {
            if (LoadTaskStatus(*task) == TransferStatusEnum::PENDING) {
                StoreTaskStatus(*task, TransferStatusEnum::FAILED);
            }
        }
        releaseInflight();
    }
}

void AscendDirectTransport::markGroupHandles(size_t engine_idx,
                                             const std::vector<void*>& handles,
                                             TransferStatusEnum status) {
    int inflight_dec = 0;
    std::vector<std::pair<size_t, void*>> local_releases;
    {
        std::lock_guard<std::mutex> lock(req_mutex_);
        for (void* handle : handles) {
            void* rel_handle = nullptr;
            size_t rel_engine = 0;
            const GroupKey group_key{handle, engine_idx, /*local_copy=*/true};
            if (finalizeGroupLocked(group_key, status, &rel_handle,
                                    &rel_engine)) {
                inflight_dec++;
            }
            if (rel_handle != nullptr) {
                local_releases.emplace_back(rel_engine, rel_handle);
            }
        }
    }
    for (const auto& [rel_engine_idx, rel_handle] : local_releases) {
        if (rel_engine_idx < local_copies_.size() &&
            local_copies_[rel_engine_idx]) {
            local_copies_[rel_engine_idx]->release(rel_handle);
        }
    }
    releaseInflight(inflight_dec);
}

void AscendDirectTransport::failLocalCopyStream(size_t engine_idx,
                                                void* handle) {
    if (engine_idx >= local_copies_.size() || !local_copies_[engine_idx]) {
        return;
    }
    std::lock_guard<std::mutex> recovery(local_copy_mutexes_[engine_idx]);
    auto handles = local_copies_[engine_idx]->failAndRecreate(
        handle, TransferStatusEnum::TIMEOUT);
    markGroupHandles(engine_idx, handles, TransferStatusEnum::TIMEOUT);
}

void AscendDirectTransport::startLocalCopy(HixlSubBatch* batch,
                                           size_t local_engine_idx, bool write,
                                           std::vector<HixlTask*> tasks,
                                           bool use_mapped_remote) {
    // Same contract as issueGroup: a queued task can be cancelled by the poller
    // only before it gets its handle, so the claim and the publication below
    // run under req_mutex_.
    auto fail_all = [&]() {
        for (auto* task : tasks) {
            task->local_copy = true;
            if (LoadTaskStatus(*task) == TransferStatusEnum::PENDING) {
                StoreTaskStatus(*task, TransferStatusEnum::FAILED);
            }
        }
    };
    if (local_engine_idx >= local_copies_.size() ||
        !local_copies_[local_engine_idx]) {
        fail_all();
        return;
    }
    // Read the name before reserving the inflight slot so a copy failure cannot
    // strand the reservation.
    const std::string local_remote = engines_[local_engine_idx]->name();

    {
        std::lock_guard<std::mutex> lock(inflight_mu_);
        inflight_.fetch_add(1, std::memory_order_acq_rel);
    }

    GroupState group;
    group.tasks.reserve(tasks.size());
    {
        std::lock_guard<std::mutex> lock(req_mutex_);
        for (auto* task : tasks) {
            if (LoadTaskStatus(*task) == TransferStatusEnum::PENDING) {
                // Same claim as issueGroup: the queued-task timeout must not
                // cancel a task whose copy is being issued.
                task->submission_claimed = true;
                group.tasks.push_back(task);
            }
        }
    }
    if (group.tasks.empty()) {
        releaseInflight();
        return;
    }

    thread_local std::vector<HixlOpDesc> t_local_copy_op_descs;
    ScratchVectorGuard<HixlOpDesc> op_descs_guard{t_local_copy_op_descs};
    t_local_copy_op_descs.clear();
    if (t_local_copy_op_descs.capacity() < group.tasks.size()) {
        t_local_copy_op_descs.reserve(group.tasks.size());
    }
    auto& op_descs = t_local_copy_op_descs;
    bool already_sorted = true;
    uintptr_t prev_remote = 0;
    uintptr_t prev_local = 0;
    for (size_t i = 0; i < group.tasks.size(); ++i) {
        auto* task = group.tasks[i];
        HixlOpDesc desc{};
        desc.local_addr = reinterpret_cast<uintptr_t>(task->request.source);
        desc.remote_addr =
            use_mapped_remote
                ? reinterpret_cast<uintptr_t>(task->mapped_remote_addr)
                : task->request.target_offset;
        desc.len = task->request.length;
        if (i > 0 && (desc.remote_addr < prev_remote ||
                      (desc.remote_addr == prev_remote &&
                       desc.local_addr < prev_local))) {
            already_sorted = false;
        }
        prev_remote = desc.remote_addr;
        prev_local = desc.local_addr;
        op_descs.push_back(desc);
    }
    // Coalesce contiguous adjacent (remote_addr, local_addr) copies to match
    // Classic LocalCopyEngine::Copy() and cut aclrtMemcpyAsync launches.
    // Sorting by remote_addr first keeps SHMEM host addresses pre-sorted for A5
    // UBDMA.
    if (op_descs.size() > 1) {
        if (!already_sorted) {
            std::sort(op_descs.begin(), op_descs.end(),
                      [](const HixlOpDesc& a, const HixlOpDesc& b) {
                          if (a.remote_addr != b.remote_addr) {
                              return a.remote_addr < b.remote_addr;
                          }
                          return a.local_addr < b.local_addr;
                      });
        }
        size_t write_idx = 0;
        for (size_t i = 1; i < op_descs.size(); ++i) {
            auto& cur = op_descs[write_idx];
            const auto& next = op_descs[i];
            if (next.len > 0 &&
                cur.len <=
                    std::numeric_limits<uintptr_t>::max() - cur.local_addr &&
                cur.len <=
                    std::numeric_limits<uintptr_t>::max() - cur.remote_addr &&
                cur.local_addr + cur.len == next.local_addr &&
                cur.remote_addr + cur.len == next.remote_addr &&
                next.len <= std::numeric_limits<size_t>::max() - cur.len) {
                cur.len += next.len;
            } else {
                ++write_idx;
                if (write_idx != i) {
                    op_descs[write_idx] = next;
                }
            }
        }
        op_descs.resize(write_idx + 1);
    }
    bool uniform_kind = false;
    if (op_descs.size() > 1) {
        const auto local_ranges_snap = localRangesSnapshot();
        if (local_ranges_snap && !local_ranges_snap->empty()) {
            const auto& local_ranges = *local_ranges_snap;
            auto find_range = [&](uint64_t addr, size_t len,
                                  size_t& hint) -> int {
                auto covers_range = [](const LocalRangeSnapshotEntry& r,
                                       uint64_t a, size_t l) {
                    if (l == 0) {
                        return a >= r.addr && a - r.addr < r.length;
                    }
                    return a >= r.addr && a - r.addr <= r.length &&
                           l <= r.length - (a - r.addr);
                };
                if (hint < local_ranges.size() &&
                    covers_range(local_ranges[hint], addr, len)) {
                    return local_ranges[hint].is_host ? 1 : 0;
                }
                for (size_t i = 0; i < local_ranges.size(); ++i) {
                    if (covers_range(local_ranges[i], addr, len)) {
                        hint = i;
                        return local_ranges[i].is_host ? 1 : 0;
                    }
                }
                return -1;
            };
            size_t local_hint = 0;
            size_t remote_hint = 0;
            int expected_local = -1;
            int expected_remote = use_mapped_remote ? 1 : -1;
            uniform_kind = true;
            for (const auto& op : op_descs) {
                const int local_host = find_range(
                    static_cast<uint64_t>(op.local_addr), op.len, local_hint);
                if (local_host < 0 ||
                    (expected_local >= 0 && local_host != expected_local)) {
                    uniform_kind = false;
                    break;
                }
                expected_local = local_host;
                if (!use_mapped_remote) {
                    const int remote_host =
                        find_range(static_cast<uint64_t>(op.remote_addr),
                                   op.len, remote_hint);
                    if (remote_host < 0 || (expected_remote >= 0 &&
                                            remote_host != expected_remote)) {
                        uniform_kind = false;
                        break;
                    }
                    expected_remote = remote_host;
                }
            }
        }
    }
    if (VLOG_IS_ON(1)) {
        size_t total_bytes = 0;
        for (const auto& op : op_descs) {
            total_bytes += op.len;
        }
        VLOG(1) << "TENT local copy ops=" << op_descs.size()
                << " bytes=" << total_bytes
                << " mapped=" << (use_mapped_remote ? 1 : 0)
                << " write=" << (write ? 1 : 0);
    }

    void* req = nullptr;
    std::vector<void*> failed_handles;
    size_t completion_group = batch->completion_groups.size();
    batch->completion_groups.push_back({local_copies_[local_engine_idx], {}});
    auto& events = batch->completion_groups.back().events;
    // Publish the handle before another batch can retire it.
    std::lock_guard<std::mutex> publish(local_copy_mutexes_[local_engine_idx]);
    auto status = local_copies_[local_engine_idx]->submit(
        write, op_descs, req, failed_handles, events, uniform_kind,
        options_.native_stream_wait);
    // HAL UBDMA and fully cleaned up failed submissions have no events.
    if (events.empty()) {
        batch->completion_groups.pop_back();
        completion_group = HixlTask::kNoCompletionGroup;
    }
    if (!failed_handles.empty()) {
        markGroupHandles(local_engine_idx, failed_handles,
                         TransferStatusEnum::FAILED);
    }
    if (!status.ok() || req == nullptr) {
        releaseInflight();
        fail_all();
        return;
    }

    const auto now = SteadyTimeInNano();
    group.status = TransferStatusEnum::PENDING;
    group.engine_idx = local_engine_idx;
    group.remote = local_remote;
    group.counted = true;
    group.local_copy = true;
    group.owner_batch = batch;
    bool publish_failed = false;
    {
        std::lock_guard<std::mutex> lock(req_mutex_);
        // As in issueGroup: the claim above keeps the queued-task timeout from
        // cancelling a task while the streams were issued, so every task in
        // group.tasks is still PENDING and is published as one group.
        const size_t batch_count = group.tasks.size();
        decltype(groups_)::iterator inserted_it;
        if (fail_local_copy_publish_) {
            // Test seam: behave as if groups_.emplace() threw (see
            // AscendDirectTransportTestPeer::failNextLocalCopyPublish).
            fail_local_copy_publish_ = false;
            publish_failed = true;
        } else {
            try {
                bool inserted = false;
                const GroupKey group_key{req, local_engine_idx,
                                         /*local_copy=*/true};
                std::tie(inserted_it, inserted) =
                    groups_.emplace(group_key, std::move(group));
                if (!inserted) {
                    publish_failed = true;
                }
            } catch (...) {
                // No handle was published; the copy request is aborted
                // and its flags released outside this lock below.
                publish_failed = true;
            }
        }
        if (!publish_failed) {
            if (batch != nullptr) {
                batch->active_groups.fetch_add(1, std::memory_order_acq_rel);
            }
            for (auto* task : inserted_it->second.tasks) {
                task->batch_size = batch_count;
                // Same honest deadline as issueGroup.
                task->start_time_ns =
                    task->accepted_time_ns > 0 ? task->accepted_time_ns : now;
                task->local_copy = true;
                task->completion_group = completion_group;
                task->local_engine_idx = local_engine_idx;
            }
            std::atomic_thread_fence(std::memory_order_release);
            for (auto* task : inserted_it->second.tasks) {
                __atomic_store_n(&task->req_handle, req, __ATOMIC_RELAXED);
            }
        }
    }
    if (publish_failed) {
        // Drain or abort before releasing this untracked request.
        // aclrtFreeHost() does not wait for queued D2H flag writes.
        // Propagate failures only for siblings that could not be drained.
        //
        // No req_mutex_ is held here: the timeout path takes the
        // LocalCopyEngine mutex before req_mutex_, so the opposite order could
        // deadlock.
        auto handles = local_copies_[local_engine_idx]->failAndRecreate(req);
        markGroupHandles(local_engine_idx, handles, TransferStatusEnum::FAILED);
        if (local_copies_[local_engine_idx]->poll(req) ==
            TransferStatusEnum::PENDING) {
            // A zero batch size marks a handle without a transport group.
            for (auto* task : tasks) {
                task->local_copy = true;
                task->batch_size = 0;
                task->start_time_ns =
                    task->accepted_time_ns > 0 ? task->accepted_time_ns : now;
                __atomic_store_n(&task->req_handle, req, __ATOMIC_RELEASE);
            }
            return;
        }
        if (completion_group != HixlTask::kNoCompletionGroup) {
            local_copies_[local_engine_idx]->releaseEvents(events);
            batch->completion_groups.pop_back();
        }
        local_copies_[local_engine_idx]->release(req);
        releaseInflight();
        fail_all();
    }
}

void AscendDirectTransport::releaseInflight(int n) {
    if (n <= 0) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(inflight_mu_);
        const int cur = inflight_.load(std::memory_order_acquire);
        inflight_.store(std::max(0, cur - n), std::memory_order_release);
    }
    inflight_cv_.notify_all();
}

void AscendDirectTransport::failEntireRoute(size_t engine_idx,
                                            const std::string& remote,
                                            TransferStatusEnum status,
                                            bool disconnect) {
    if (!disconnect) {
        int inflight_dec = 0;
        {
            std::lock_guard<std::mutex> lock(req_mutex_);
            auto it = route_groups_.find({engine_idx, remote});
            std::vector<void*> handles;
            if (it != route_groups_.end()) {
                handles = it->second;
            }
            for (void* handle : handles) {
                const GroupKey group_key{handle, engine_idx,
                                         /*local_copy=*/false};
                if (finalizeGroupLocked(group_key, status)) {
                    inflight_dec++;
                }
            }
        }
        // Never acquire inflight_mu_ while holding req_mutex_: submit waits on
        // inflight_mu_ and later takes req_mutex_.
        releaseInflight(inflight_dec);
        return;
    }

    // Disconnect path (timeout): hold groups PENDING and inflight_ pinned
    // while disconnectOnTimeout() aborts in-flight device DMA, so neither
    // callers can reuse buffers nor uninstall()/quiesce() can destroy
    // engines_[engine_idx] before Disconnect finishes.
    std::vector<void*> to_finalize;
    {
        std::lock_guard<std::mutex> lock(req_mutex_);
        auto it = route_groups_.find({engine_idx, remote});
        if (it != route_groups_.end()) {
            for (void* handle : it->second) {
                const GroupKey group_key{handle, engine_idx,
                                         /*local_copy=*/false};
                auto git = groups_.find(group_key);
                if (git != groups_.end() && !git->second.disconnecting) {
                    git->second.disconnecting = true;
                    to_finalize.push_back(handle);
                }
            }
            route_groups_.erase(it);
        }
    }
    if (!to_finalize.empty() && engine_idx < engines_.size() &&
        engines_[engine_idx]) {
        (void)engines_[engine_idx]->disconnectOnTimeout(
            remote, kAscendTimeoutDisconnectMs);
    }
    int inflight_dec = 0;
    {
        std::lock_guard<std::mutex> lock(req_mutex_);
        // Only finalize the handles that were marked disconnecting before
        // disconnectOnTimeout() ran; any group newly submitted on a fresh
        // post-disconnect session was not aborted by that disconnect.
        for (void* handle : to_finalize) {
            const GroupKey group_key{handle, engine_idx, /*local_copy=*/false};
            if (finalizeGroupLocked(group_key, status,
                                    /*local_release_handle=*/nullptr,
                                    /*local_release_engine=*/nullptr,
                                    /*allow_disconnecting=*/true)) {
                inflight_dec++;
            }
        }
    }
    releaseInflight(inflight_dec);
}

bool AscendDirectTransport::finalizeGroupLocked(
    const GroupKey& key, TransferStatusEnum terminal_status,
    void** local_release_handle, size_t* local_release_engine,
    bool allow_disconnecting) {
    auto git = groups_.find(key);
    if (git == groups_.end()) {
        return false;
    }
    GroupState& group = git->second;
    if (group.disconnecting && !allow_disconnecting) {
        return false;
    }
    if (group.status == TransferStatusEnum::PENDING) {
        group.status = terminal_status;
    }
    const TransferStatusEnum final_status = group.status;
    // Publish bytes and terminal status across all tasks in the group with one
    // release fence instead of locking req_mutex_ per polled task.
    if (final_status == TransferStatusEnum::COMPLETED) {
        for (size_t i = group.tasks.size(); i-- > 0;) {
            HixlTask* task = group.tasks[i];
            TransferStatusEnum cur;
            __atomic_load(&task->status_word, &cur, __ATOMIC_RELAXED);
            if (cur == TransferStatusEnum::PENDING) {
                __atomic_store_n(&task->transferred_bytes, task->request.length,
                                 __ATOMIC_RELAXED);
            }
        }
    }
    std::atomic_thread_fence(std::memory_order_release);
    for (size_t i = group.tasks.size(); i-- > 0;) {
        HixlTask* task = group.tasks[i];
        TransferStatusEnum cur;
        __atomic_load(&task->status_word, &cur, __ATOMIC_RELAXED);
        if (cur == TransferStatusEnum::PENDING) {
            __atomic_store(&task->status_word, &final_status, __ATOMIC_RELAXED);
        }
    }
    const bool release = group.counted;
    group.counted = false;
    if (group.owner_batch != nullptr) {
        group.owner_batch->active_groups.fetch_sub(1,
                                                   std::memory_order_acq_rel);
        group.owner_batch = nullptr;
    }
    if (!group.local_copy) {
        auto route_it = route_groups_.find({group.engine_idx, group.remote});
        if (route_it != route_groups_.end()) {
            auto& handles = route_it->second;
            handles.erase(
                std::remove(handles.begin(), handles.end(), key.handle),
                handles.end());
            if (handles.empty()) {
                route_groups_.erase(route_it);
            }
        }
    }
    if (local_release_handle != nullptr && local_release_engine != nullptr &&
        group.local_copy) {
        *local_release_handle = key.handle;
        *local_release_engine = group.engine_idx;
    }
    groups_.erase(git);
    return release;
}

void AscendDirectTransport::abandonGroup(const std::vector<HixlTask*>& tasks) {
    for (auto* task : tasks) {
        if (LoadTaskStatus(*task) == TransferStatusEnum::PENDING) {
            StoreTaskStatus(*task, TransferStatusEnum::FAILED);
        }
    }
    releaseInflight();
}

Status AscendDirectTransport::getTransferStatus(SubBatchRef batch, int task_id,
                                                TransferStatus& status) {
    if (!batch) {
        return Status::InvalidArgument("Invalid HIXL sub-batch" LOC_MARK);
    }
    auto* hixl_batch = static_cast<HixlSubBatch*>(batch);
    if (task_id < 0 ||
        task_id >= static_cast<int>(hixl_batch->task_list.size())) {
        return Status::InvalidArgument("Invalid task id" LOC_MARK);
    }
    auto& task = hixl_batch->task_list[task_id];
    auto current = LoadTaskStatus(task);
    if (current != TransferStatusEnum::PENDING) {
        status = TransferStatus{current, LoadTaskBytes(task)};
        return Status::OK();
    }

    void* const handle = LoadTaskHandle(task);
    const auto now = SteadyTimeInNano();
    if (handle == nullptr) {
        // Queued for a transfer worker or a local copy, neither of which has
        // published the group handle yet. A task that waits longer than the
        // transfer timeout is timed out here instead of reporting PENDING
        // forever, but only while no worker has claimed it: a claimed task is
        // already part of an issued request (or is about to be), and reporting
        // it terminal while that request still writes its buffers would let the
        // caller reuse them. A claimed task therefore stays PENDING until its
        // group handle is published; the group timeout below then applies with
        // a deadline counted from the submission. The cancel runs under
        // req_mutex_, the same lock the worker claims tasks under, so the
        // worker either drops the task or excludes it from the request and
        // returns the inflight reservation.
        const int64_t accepted = task.accepted_time_ns;
        if (accepted > 0 && now - accepted > transfer_timeout_ns_) {
            std::lock_guard<std::mutex> lock(req_mutex_);
            if (LoadTaskHandle(task) == nullptr &&
                LoadTaskStatus(task) == TransferStatusEnum::PENDING &&
                !task.submission_claimed) {
                StoreTaskStatus(task, TransferStatusEnum::TIMEOUT);
                LOG(WARNING) << "AscendDirectTransport: task " << task_id
                             << " timed out while queued ("
                             << (now - accepted) / kMillisToNano << " ms > "
                             << options_.transfer_timeout_ms
                             << " ms), canceled before submission";
            }
        }
        status = TransferStatus{LoadTaskStatus(task), LoadTaskBytes(task)};
        return Status::OK();
    }

    const GroupKey group_key{handle, task.local_engine_idx, task.local_copy};

    if (task.start_time_ns > 0 &&
        (now - task.start_time_ns) > transfer_timeout_ns_) {
        t_poll_cache.invalidate(transport_id_, task.local_engine_idx, handle,
                                task.local_copy);
        if (task.local_copy) {
            failLocalCopyStream(task.local_engine_idx, handle);
        } else {
            // A caller-judged HIXL timeout must disconnect the peer: no cancel
            // API exists, and Disconnect aborts the request's device DMA.
            // If another thread is already running disconnectOnTimeout() for
            // this group, keep returning PENDING until Disconnect completes.
            failEntireRoute(task.local_engine_idx,
                            hixl_batch->remoteName(task.remote_hixl_idx),
                            TransferStatusEnum::TIMEOUT, /*disconnect=*/true);
            if (LoadTaskStatus(task) == TransferStatusEnum::PENDING) {
                std::lock_guard<std::mutex> lock(req_mutex_);
                auto git = groups_.find(group_key);
                if (git == groups_.end() &&
                    LoadTaskStatus(task) == TransferStatusEnum::PENDING) {
                    StoreTaskStatus(task, TransferStatusEnum::TIMEOUT);
                }
            }
        }
        // An unpublished copy has no transport group to retire its handle.
        // Fall through to the local poll/release path after retrying recovery.
        if (!task.local_copy || task.batch_size != 0) {
            status = TransferStatus{LoadTaskStatus(task), LoadTaskBytes(task)};
            return Status::OK();
        }
    }

    if (task.local_copy) {
        const int64_t local_cache_ns =
            (task.start_time_ns > 0 &&
             now - task.start_time_ns >= kFastLocalCopyPollWindowNs)
                ? kSlowLocalCopyPollCacheNs
                : kFastLocalCopyPollCacheNs;
        if (auto* cached =
                t_poll_cache.find(transport_id_, task.local_engine_idx, handle,
                                  /*local_copy=*/true);
            cached != nullptr && cached->last_poll_ns != 0 &&
            now - cached->last_poll_ns < local_cache_ns) {
            status = TransferStatus{LoadTaskStatus(task), LoadTaskBytes(task)};
            return Status::OK();
        }
        t_poll_cache.record(transport_id_, task.local_engine_idx, handle,
                            /*local_copy=*/true, now);
        if (task.local_engine_idx >= local_copies_.size() ||
            !local_copies_[task.local_engine_idx]) {
            t_poll_cache.invalidate(transport_id_, task.local_engine_idx,
                                    handle, /*local_copy=*/true);
            if (LoadTaskStatus(task) == TransferStatusEnum::PENDING) {
                StoreTaskStatus(task, TransferStatusEnum::FAILED);
            }
        } else {
            const auto mapped =
                local_copies_[task.local_engine_idx]->poll(handle);
            if (mapped != TransferStatusEnum::PENDING) {
                t_poll_cache.invalidate(transport_id_, task.local_engine_idx,
                                        handle, /*local_copy=*/true);
                bool release = false;
                void* local_handle = nullptr;
                size_t local_engine = 0;
                if (task.batch_size == 0) {
                    release =
                        local_copies_[task.local_engine_idx]->release(handle);
                    StoreTaskStatus(task, TransferStatusEnum::FAILED);
                } else {
                    std::lock_guard<std::mutex> lock(req_mutex_);
                    auto git = groups_.find(group_key);
                    if (LoadTaskStatus(task) == TransferStatusEnum::PENDING &&
                        git != groups_.end() &&
                        git->second.owner_batch == hixl_batch) {
                        release = finalizeGroupLocked(
                            group_key, mapped, &local_handle, &local_engine);
                    }
                }
                if (local_handle != nullptr &&
                    local_engine < local_copies_.size() &&
                    local_copies_[local_engine]) {
                    local_copies_[local_engine]->release(local_handle);
                }
                if (release) {
                    releaseInflight();
                }
            }
        }
        status = TransferStatus{LoadTaskStatus(task), LoadTaskBytes(task)};
        return Status::OK();
    }

    // The thread-local poll cache skips the lock and HIXL query while the
    // group is still pending; completed/failed sibling tasks return lock-free
    // via LoadTaskStatus() at the top of getTransferStatus().
    const int64_t group_cache_ns =
        (task.start_time_ns > 0 &&
         now - task.start_time_ns >= kFastGroupPollWindowNs)
            ? kSlowGroupPollCacheNs
            : kFastGroupPollCacheNs;
    if (auto* cached = t_poll_cache.find(transport_id_, task.local_engine_idx,
                                         handle, /*local_copy=*/false);
        cached != nullptr && cached->last_poll_ns != 0 &&
        now - cached->last_poll_ns < group_cache_ns) {
        status = TransferStatus{LoadTaskStatus(task), LoadTaskBytes(task)};
        return Status::OK();
    }

    {
        // Collapse the per-task polls of one HIXL request into one query per
        // window: HIXL serializes status queries per peer, and a group can
        // hold thousands of tasks that all read the same completion.
        std::lock_guard<std::mutex> lock(req_mutex_);
        auto git = groups_.find(group_key);
        if (git == groups_.end()) {
            // Another poller already finalized and retired this group; do not
            // query HIXL on a retired TransferReq handle.
            t_poll_cache.invalidate(transport_id_, task.local_engine_idx,
                                    handle, /*local_copy=*/false);
            status = TransferStatus{LoadTaskStatus(task), LoadTaskBytes(task)};
            return Status::OK();
        }
        if (git->second.disconnecting) {
            status = TransferStatus{TransferStatusEnum::PENDING, 0};
            return Status::OK();
        }
        if (git->second.last_poll_ns != 0 &&
            now - git->second.last_poll_ns < group_cache_ns) {
            t_poll_cache.record(transport_id_, task.local_engine_idx, handle,
                                /*local_copy=*/false, git->second.last_poll_ns);
            status = TransferStatus{LoadTaskStatus(task), LoadTaskBytes(task)};
            return Status::OK();
        }
        git->second.last_poll_ns = now;
        t_poll_cache.record(transport_id_, task.local_engine_idx, handle,
                            /*local_copy=*/false, now);
    }

    if (task.local_engine_idx >= engines_.size() ||
        !engines_[task.local_engine_idx]) {
        t_poll_cache.invalidate(transport_id_, task.local_engine_idx, handle,
                                /*local_copy=*/false);
        failEntireRoute(task.local_engine_idx,
                        hixl_batch->remoteName(task.remote_hixl_idx),
                        TransferStatusEnum::FAILED, /*disconnect=*/false);
        if (LoadTaskStatus(task) == TransferStatusEnum::PENDING) {
            StoreTaskStatus(task, TransferStatusEnum::FAILED);
        }
        status = TransferStatus{LoadTaskStatus(task), LoadTaskBytes(task)};
        return Status::OK();
    }

    HixlXferState xfer_status = HixlXferState::Waiting;
    auto err =
        engines_[task.local_engine_idx]->getTransferStatus(handle, xfer_status);
    const auto mapped = FromHixlState(xfer_status);
    if (!err.ok() || mapped == TransferStatusEnum::FAILED) {
        t_poll_cache.invalidate(transport_id_, task.local_engine_idx, handle,
                                /*local_copy=*/false);
        // Verify the handle still belongs to this live task/batch before
        // failing the entire route: a concurrent poller may have already
        // retired this HIXL handle between unlocking req_mutex_ and querying.
        bool still_live = false;
        {
            std::lock_guard<std::mutex> lock(req_mutex_);
            auto git = groups_.find(group_key);
            still_live = LoadTaskStatus(task) == TransferStatusEnum::PENDING &&
                         git != groups_.end() &&
                         git->second.owner_batch == hixl_batch &&
                         !git->second.disconnecting;
        }
        if (still_live) {
            failEntireRoute(task.local_engine_idx,
                            hixl_batch->remoteName(task.remote_hixl_idx),
                            TransferStatusEnum::FAILED, /*disconnect=*/false);
        }
    } else if (mapped == TransferStatusEnum::TIMEOUT) {
        t_poll_cache.invalidate(transport_id_, task.local_engine_idx, handle,
                                /*local_copy=*/false);
        bool still_live = false;
        {
            std::lock_guard<std::mutex> lock(req_mutex_);
            auto git = groups_.find(group_key);
            still_live = LoadTaskStatus(task) == TransferStatusEnum::PENDING &&
                         git != groups_.end() &&
                         git->second.owner_batch == hixl_batch &&
                         !git->second.disconnecting;
        }
        if (still_live) {
            failEntireRoute(task.local_engine_idx,
                            hixl_batch->remoteName(task.remote_hixl_idx),
                            TransferStatusEnum::TIMEOUT, /*disconnect=*/true);
        }
    } else if (mapped == TransferStatusEnum::COMPLETED) {
        t_poll_cache.invalidate(transport_id_, task.local_engine_idx, handle,
                                /*local_copy=*/false);
        bool release = false;
        {
            std::lock_guard<std::mutex> lock(req_mutex_);
            auto git = groups_.find(group_key);
            if (LoadTaskStatus(task) == TransferStatusEnum::PENDING &&
                git != groups_.end() && git->second.owner_batch == hixl_batch) {
                release = finalizeGroupLocked(group_key,
                                              TransferStatusEnum::COMPLETED);
            }
        }
        if (release) {
            releaseInflight();
        }
    }

    status = TransferStatus{LoadTaskStatus(task), LoadTaskBytes(task)};
    return Status::OK();
}

Status AscendDirectTransport::addMemoryBuffer(BufferDesc& desc,
                                              const MemoryOptions& options) {
    if (engines_.empty()) {
        return Status::InternalError(
            "HIXL engines are not initialized" LOC_MARK);
    }
    const size_t engine_idx = currentEngineIndex();
    const bool is_host_mem =
        IsHostMem(desc.location, reinterpret_cast<void*>(desc.addr));
    bool host = is_host_mem;
#ifdef TENT_HAS_ASCEND_ALLOCATOR
    // Direct ACL VMM host memory (shm_helper's agent+fabric path) is not known
    // to HIXL's allocator bookkeeping, so HIXL only auto-corrects the MEM_TYPE
    // of buffers it allocated itself through adxl::MallocMem. Export it as
    // device memory, the same classification the classic transport uses.
    if (host && options_.use_fabric_mem &&
        mooncake::ascend_is_direct_vmm_memory(
            reinterpret_cast<void*>(desc.addr), desc.length)) {
        host = false;
    }
#endif
    if (engine_idx >= engines_.size() || !engines_[engine_idx]) {
        return Status::InternalError("Invalid HIXL engine index" LOC_MARK);
    }
    CHECK_STATUS(engines_[engine_idx]->registerMem(
        reinterpret_cast<void*>(desc.addr), desc.length, host,
        options.perm == kLocalReadWrite));
    {
        std::lock_guard<std::mutex> lock(local_mem_mutex_);
        local_mem_ranges_[desc.addr] = LocalMemRange{desc.length, is_host_mem};
        rebuildLocalRangesSnapshotLocked();
        if (host && !options_.use_fabric_mem) {
            pinHostMemoryForAddrLocked(reinterpret_cast<void*>(desc.addr),
                                       desc.length,
                                       engines_[engine_idx]->context());
        }
    }
#ifdef TENT_HAS_ASCEND_ALLOCATOR
    if (host) {
        std::string shared_handle;
        if (mooncake::ascend_get_shared_host_handle(
                reinterpret_cast<void*>(desc.addr), &shared_handle)) {
            desc.shm_path = std::move(shared_handle);
        }
    }
#endif
    desc.transports.push_back(TransportType::AscendDirect);
    desc.transport_attrs[TransportType::AscendDirect] =
        std::to_string(engine_idx);
    return Status::OK();
}

Status AscendDirectTransport::addMemoryBuffer(
    std::vector<BufferDesc>& desc_list, const MemoryOptions& options) {
    auto rollback = [&](const std::vector<void*>& registered) {
        for (void* addr : registered) {
            BufferDesc cleanup{};
            cleanup.addr = reinterpret_cast<uint64_t>(addr);
            (void)removeMemoryBuffer(cleanup);
        }
    };
    std::vector<void*> registered;
    registered.reserve(desc_list.size());
    std::vector<BufferDesc> shared_records;
    for (auto& desc : desc_list) {
        // Standalone multi-engine registration:
        // - standalone_pairwise_ registers each segment across ALL engines for
        //   pairwise remote routing.
        // - Otherwise on A5 SoCs, dual_engine_ registers each segment onto
        //   two same-NUMA neighbor engines (DualEngineIndices).
        const bool multi_engine =
            options_.agent_mode && (standalone_pairwise_ || dual_engine_) &&
            engines_.size() > 1 && options.perm != kLocalReadWrite;
        if (!multi_engine) {
            auto status = addMemoryBuffer(desc, options);
            if (!status.ok()) {
                rollback(registered);
                return status;
            }
            registered.push_back(reinterpret_cast<void*>(desc.addr));
            continue;
        }
        if (standalone_pairwise_) {
            const char* buffer_pool =
                GetAscendEnv("MC_ASCEND_BUFFER_POOL", "ASCEND_BUFFER_POOL");
            if (buffer_pool != nullptr && buffer_pool[0] != '\0' &&
                std::strcmp(buffer_pool, "0:0") != 0) {
                rollback(registered);
                return Status::InvalidArgument(
                    "MC_ASCEND_STANDALONE_PAIRWISE/"
                    "ASCEND_STANDALONE_PAIRWISE requires "
                    "MC_ASCEND_BUFFER_POOL/ASCEND_BUFFER_POOL=0:0" LOC_MARK);
            }
        }
        std::vector<size_t> target_engines;
        if (standalone_pairwise_) {
            target_engines.resize(engines_.size());
            std::iota(target_engines.begin(), target_engines.end(), size_t{0});
        } else {
            target_engines = mooncake::DualEngineIndices(currentEngineIndex(),
                                                         engines_.size());
        }
        const bool is_host_mem =
            IsHostMem(desc.location, reinterpret_cast<void*>(desc.addr));
        bool host = is_host_mem;
#ifdef TENT_HAS_ASCEND_ALLOCATOR
        if (host && options_.use_fabric_mem &&
            mooncake::ascend_is_direct_vmm_memory(
                reinterpret_cast<void*>(desc.addr), desc.length)) {
            host = false;
        }
#endif
        std::vector<size_t> registered_engines;
        Status register_error = Status::OK();
        for (size_t engine_idx : target_engines) {
            if (engine_idx >= engines_.size() || !engines_[engine_idx]) {
                register_error =
                    Status::InternalError("Invalid HIXL engine index" LOC_MARK);
                break;
            }
            auto status = engines_[engine_idx]->registerMem(
                reinterpret_cast<void*>(desc.addr), desc.length, host,
                options.perm == kLocalReadWrite);
            if (!status.ok()) {
                register_error = status;
                break;
            }
            registered_engines.push_back(engine_idx);
        }
        if (!register_error.ok()) {
            for (size_t engine_idx : registered_engines) {
                (void)engines_[engine_idx]->deregisterMem(
                    reinterpret_cast<void*>(desc.addr));
            }
            rollback(registered);
            return register_error;
        }
#ifdef TENT_HAS_ASCEND_ALLOCATOR
        if (host) {
            std::string shared_handle;
            if (mooncake::ascend_get_shared_host_handle(
                    reinterpret_cast<void*>(desc.addr), &shared_handle)) {
                desc.shm_path = std::move(shared_handle);
            }
        }
#endif
        desc.transports.push_back(TransportType::AscendDirect);
        desc.transport_attrs[TransportType::AscendDirect] =
            std::to_string(target_engines.front());
        {
            std::lock_guard<std::mutex> lock(local_mem_mutex_);
            local_mem_ranges_[desc.addr] =
                LocalMemRange{desc.length, is_host_mem};
            rebuildLocalRangesSnapshotLocked();
            if (host && !options_.use_fabric_mem && !target_engines.empty()) {
                pinHostMemoryForAddrLocked(
                    reinterpret_cast<void*>(desc.addr), desc.length,
                    engines_[target_engines.front()]->context());
            }
        }
        registered.push_back(reinterpret_cast<void*>(desc.addr));
        for (size_t i = 1; i < target_engines.size(); ++i) {
            BufferDesc extra = desc;
            extra.transport_attrs[TransportType::AscendDirect] =
                std::to_string(target_engines[i]);
            shared_records.push_back(std::move(extra));
        }
    }
    desc_list.insert(desc_list.end(), shared_records.begin(),
                     shared_records.end());
    return Status::OK();
}

Status AscendDirectTransport::removeMemoryBuffer(BufferDesc& desc) {
    Status first_error = Status::OK();
    for (auto& engine : engines_) {
        if (!engine) {
            continue;
        }
        auto status = engine->deregisterMem(reinterpret_cast<void*>(desc.addr));
        if (!status.ok() && first_error.ok()) {
            first_error = status;
        }
    }
    if (first_error.ok()) {
        std::lock_guard<std::mutex> lock(local_mem_mutex_);
        local_mem_ranges_.erase(desc.addr);
        rebuildLocalRangesSnapshotLocked();
        releaseHostPinLocked(desc.addr);
    }
    return first_error;
}

}  // namespace tent
}  // namespace mooncake
