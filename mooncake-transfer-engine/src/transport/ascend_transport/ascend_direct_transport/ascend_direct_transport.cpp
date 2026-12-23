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

#include "transport/ascend_transport/ascend_direct_transport/ascend_direct_transport.h"
#include "transport/ascend_transport/ascend_direct_transport/context_manager.h"
#include "transport/ascend_transport/ascend_direct_transport/utils.h"

#include <glog/logging.h>

#include <atomic>
#include <cassert>
#include <limits>
#include <memory>
#include <numeric>
#include <string>
#include <random>

#include "ascend_allocator.h"
#include "common.h"
#include "config.h"
#include "transfer_engine.h"
#include "transfer_metadata.h"
#include "transport/transport.h"

namespace mooncake {
namespace {

constexpr uintptr_t kHccsDeviceMemAlignment = 2 * 1024 * 1024;

bool ValidLocalMemoryRange(uintptr_t address, size_t length) {
    return length != 0 &&
           length <= std::numeric_limits<uintptr_t>::max() - address;
}

// A fallback submission holds one immutable descriptor, so all its requests
// can share the choice between the range index and an original-order scan.
bool CanUseLocalBufferIndex(const TransferMetadata::SegmentDesc* desc) {
    if (desc == nullptr) return false;
    const auto& index = desc->buffer_range_index;
    return !index.overlaps() && index.size() == desc->buffers.size();
}

constexpr int32_t kNoBoundContext = -1;
constexpr int32_t kDeviceQueryFailed = -2;

int32_t ResolveCurrentEngineId(bool agent_mode) {
    if (!agent_mode) return 0;
    // A context-less background submitter can use registration routing without
    // calling aclrtGetDevice, which would report an error for this normal case.
    aclrtContext context = nullptr;
    if (aclrtGetCurrentContext(&context) != ACL_ERROR_NONE ||
        context == nullptr) {
        return kNoBoundContext;
    }
    int32_t device = -1;
    if (aclrtGetDevice(&device) != ACL_ERROR_NONE) {
        LOG(ERROR) << "aclrtGetDevice failed, errmsg: " << aclGetRecentErrMsg();
        return kDeviceQueryFailed;
    }
    return device;
}

Status LocalEngineResolutionError(int32_t caller_engine) {
    if (caller_engine == kDeviceQueryFailed) {
        const char* detail = aclGetRecentErrMsg();
        return Status::Context(std::string("aclrtGetDevice failed") +
                               (detail ? ": " + std::string(detail) : ""));
    }
    return Status::Context("Cannot resolve Ascend local memory engine");
}

int ResolveAscendMemType(const std::string& location, void* addr,
                         hixl::MemType& mem_type) {
    if (location.starts_with("cpu")) {
        mem_type = hixl::MEM_HOST;
        return 0;
    }
    if (location.starts_with("npu")) {
        mem_type = hixl::MEM_DEVICE;
        return 0;
    }
    if (location != kWildcardLocation) {
        LOG(ERROR) << "location:" << location << " is not supported.";
        return ERR_INVALID_ARGUMENT;
    }
    aclrtPtrAttributes attributes;
    CHECK_ACL(aclrtPointerGetAttributes(addr, &attributes));
    if (attributes.location.type == ACL_MEM_LOCATION_TYPE_HOST) {
        mem_type = hixl::MEM_HOST;
    } else if (attributes.location.type == ACL_MEM_LOCATION_TYPE_DEVICE) {
        mem_type = hixl::MEM_DEVICE;
    } else {
        LOG(INFO) << "mem addr:" << addr
                  << " can not be recognized, try set to host mem.";
        mem_type = hixl::MEM_HOST;
    }
    return 0;
}

int StampBufferDeviceId(TransferMetadata::BufferDesc& buffer_desc) {
    int32_t device_id = -1;
    CHECK_ACL(aclrtGetDevice(&device_id));
    buffer_desc.device_id = device_id;
    return 0;
}

void InitializeSlice(const Transport::TransferRequest& request,
                     int32_t current_engine_id, Transport::TransferTask* task,
                     Transport::Slice* slice) {
    slice->source_addr = request.source;
    slice->length = request.length;
    slice->opcode = request.opcode;
    slice->target_id = request.target_id;
    slice->ascend_direct.dest_addr = request.target_offset;
    slice->ascend_direct.engine_id = current_engine_id;
    slice->task = task;
    slice->status = Transport::Slice::PENDING;
    slice->ts = 0;
}

}  // namespace

AscendSlicePool& AscendSlicePool::get() {
    thread_local AscendSlicePool pool;
    return pool;
}

AscendDirectTransport::AscendDirectTransport() = default;

AscendDirectTransport::~AscendDirectTransport() {
    VLOG(1) << "AscendDirectTransport destructor called";

    if (dispatcher_) {
        dispatcher_->stop();
    }

    if (transfer_executor_) {
        transfer_executor_->finalize();
    }
}

int AscendDirectTransport::install(std::string& local_server_name,
                                   std::shared_ptr<TransferMetadata> meta,
                                   std::shared_ptr<Topology> topo) {
    LOG(INFO) << "install AscendDirectTransport for: " << local_server_name;
    // Call base class install method
    int ret = Transport::install(local_server_name, meta, topo);
    if (ret != 0) {
        LOG(ERROR) << "Failed to install base transport";
        return ret;
    }
    ret = allocateLocalSegmentID();
    if (ret) {
        LOG(ERROR)
            << "AscendDirectTransport: cannot allocate local segment, ret: "
            << ret;
        return ret;
    }
    TransferExecutorBase::InitParams exec_params;
    exec_params.metadata = metadata_;
    exec_params.local_engine_contexts = local_engine_contexts_;
    exec_params.local_engine_device_ids = local_engine_device_ids_;
    exec_params.base_port = base_port_;
    exec_params.agent_mode = agent_mode_;
    exec_params.roce_mode = roce_mode_;
    exec_params.use_fabric_mem = use_fabric_mem_;

    transfer_executor_ = TransferExecutorBase::Create(exec_params);
    ret = transfer_executor_->initialize();
    if (ret) {
        LOG(ERROR)
            << "AscendDirectTransport: TransferExecutor init failed, ret: "
            << ret;
        return ret;
    }
    ret = metadata_->updateLocalSegmentDesc();
    if (ret) {
        LOG(ERROR) << "cannot publish segments, "
                      "check the availability of metadata storage, ret: "
                   << ret;
        return ret;
    }

    dispatcher_ = std::make_unique<DefaultSliceDispatcher>(
        transfer_executor_.get(), local_engine_contexts_,
        local_engine_device_ids_);
    LOG(INFO) << "AscendDirectTransport: dispatcher=DefaultSliceDispatcher"
              << ", agent_mode=" << agent_mode_ << ", roce_mode=" << roce_mode_
              << ", local_devices=" << local_engine_device_ids_.size();
    return 0;
}

int AscendDirectTransport::addEngineToSegmentDesc(int32_t device_id,
                                                  aclrtContext context,
                                                  const std::string& host_ip,
                                                  SegmentDesc* desc) {
    uint16_t listen_port = FindAdxlListenPort(base_port_, device_id);
    if (listen_port == 0) {
        LOG(ERROR) << "Find available port failed for device: " << device_id;
        return FAILED;
    }
    local_engine_contexts_.push_back(context);
    local_engine_device_ids_.push_back(device_id);
    desc->rank_info.endpoints.push_back(
        GenAdxlEngineName(host_ip, listen_port));
    return 0;
}

int AscendDirectTransport::allocateLocalSegmentID() {
    auto desc = std::make_shared<SegmentDesc>();
    if (!desc) return ERR_MEMORY;
    desc->name = local_server_name_;
    desc->protocol = "ascend";

    agent_mode_ = globalConfig().ascend_agent_mode;
    pairwise_ = agent_mode_ && globalConfig().ascend_standalone_pairwise;
    roce_mode_ = IsRoceModeEnabled();
    // Only a Store-init TE may use fabric mem; gate on ascend_store_te_init so
    // a P2P/HCCS TE does not inherit a Store TE's fabric flag left in the
    // process-global config.
    use_fabric_mem_ = globalConfig().ascend_use_fabric_mem &&
                      globalConfig().ascend_store_te_init;
    // Snapshot the role-resolved protocol. ascend_store_te_init is cleared
    // after install, so a later read of the raw env would see the wrong
    // subtree.
    hccs_device_protocol_ = HasHccsDeviceProtocolDescInGlobalResourceConfig(
        ResolveAscendGlobalResourceConfig(
            getEnvWithFallback("MC_ASCEND_GLOBAL_RESOURCE_CONFIG",
                               "ASCEND_GLOBAL_RESOURCE_CONFIG"))
            .c_str());
    LOG(INFO) << "[AscendTE] init local segment, te is created for store="
              << (globalConfig().ascend_store_te_init ? "true" : "false")
              << ", roce_mode=" << (roce_mode_ ? "true" : "false")
              << ", use_fabric_mem=" << (use_fabric_mem_ ? "true" : "false")
              << ", hccs_device_protocol="
              << (hccs_device_protocol_ ? "true" : "false")
              << (agent_mode_
                      ? ", launched as standalone real client (manages all "
                        "local NPU devices)"
                      : "");
    const char* adxl_base_port =
        getEnvWithFallback("MC_ASCEND_BASE_PORT", "ASCEND_BASE_PORT");
    if (adxl_base_port) {
        std::optional<int32_t> base_port =
            parseFromString<int32_t>(adxl_base_port);
        if (base_port.has_value()) {
            base_port_ = base_port.value();
            LOG(INFO) << "Set base port to:" << base_port_;
        } else {
            LOG(WARNING) << "MC_ASCEND_BASE_PORT/ASCEND_BASE_PORT is not "
                            "valid, value:"
                         << adxl_base_port;
        }
    }
    const auto [host_ip, port] = parseHostNameWithPort(local_server_name_);
    (void)port;
    desc->rank_info.hostIp = host_ip;
    desc->rank_info.boot_id = LocalHostBootId();
    uint32_t device_count = 0;
    CHECK_ACL(aclrtGetDeviceCount(&device_count));
    if (agent_mode_) {
        auto& ctx_mgr = ContextManager::getInstance();
        if (!ctx_mgr.isInitialized()) {
            LOG(ERROR) << "ContextManager is not initialized.";
            return -1;
        }
        if (device_count != ctx_mgr.getDeviceCount()) {
            LOG(WARNING) << "ACL device count " << device_count
                         << " differs from ContextManager device count "
                         << ctx_mgr.getDeviceCount();
        }
        for (uint32_t device_id = 0; device_id < ctx_mgr.getDeviceCount();
             ++device_id) {
            aclrtContext engine_context =
                ctx_mgr.getContext(static_cast<int32_t>(device_id));
            auto ret =
                addEngineToSegmentDesc(static_cast<int32_t>(device_id),
                                       engine_context, host_ip, desc.get());
            if (ret != 0) return ret;
        }
    } else {
        // get device from user context
        int32_t device_logic_id = 0;
        CHECK_ACL(aclrtGetDevice(&device_logic_id));
        aclrtContext engine_context = nullptr;
        CHECK_ACL(aclrtGetCurrentContext(&engine_context));
        auto ret = addEngineToSegmentDesc(device_logic_id, engine_context,
                                          host_ip, desc.get());
        if (ret != 0) return ret;
    }
    dual_engine_ = agent_mode_ && !pairwise_ &&
                   local_engine_contexts_.size() > 1 && IsAscendA5Soc();
    if (pairwise_) {
        LOG(INFO) << "[AscendTE] Standalone pairwise registration enabled for "
                  << local_engine_contexts_.size()
                  << " engines (all local engines per segment)";
    } else if (dual_engine_) {
        LOG(INFO) << "[AscendTE] A5 dual-engine registration enabled for "
                  << local_engine_contexts_.size()
                  << " engines (2 engines per segment)";
    }
    metadata_->addLocalSegment(LOCAL_SEGMENT_ID, local_server_name_,
                               std::move(desc));
    return 0;
}

int32_t AscendDirectTransport::resolveLocalEngine(
    const TransferRequest& request, const SegmentDesc* local_desc,
    bool use_range_index) const {
    const auto address = reinterpret_cast<uintptr_t>(request.source);
    if (local_desc == nullptr ||
        !ValidLocalMemoryRange(address, request.length)) {
        return -1;
    }
    const auto valid_engine = [this](int32_t engine) {
        return engine >= 0 &&
               static_cast<size_t>(engine) < local_engine_contexts_.size();
    };
    const auto& buffers = local_desc->buffers;
    if (use_range_index) {
        const int found = local_desc->buffer_range_index.findCovering(
            address, request.length);
        if (found < 0) return -1;
        const int32_t engine = buffers[found].device_id;
        return valid_engine(engine) ? engine : -1;
    }

    // Duplicate aliases and nested ranges cannot use findCovering. Match
    // RDMA's original-order scan and use the first valid covering engine.
    for (const auto& buffer : buffers) {
        if (bufferCoversRange(buffer.addr, buffer.length, address,
                              request.length) &&
            valid_engine(buffer.device_id)) {
            return buffer.device_id;
        }
    }
    return -1;
}

Status AscendDirectTransport::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries) {
    auto& batch_desc = *((BatchDesc*)(batch_id));
    if (batch_desc.task_list.size() + entries.size() > batch_desc.batch_size) {
        LOG(ERROR) << "AscendDirectTransport: Exceed the limitation of current "
                      "batch's capacity";
        return Status::InvalidArgument(
            "AscendDirectTransport: Exceed the limitation of capacity, batch "
            "id: " +
            std::to_string(batch_id));
    }

    const int32_t current_engine_id = ResolveCurrentEngineId(agent_mode_);
    std::vector<int32_t> engine_ids;
    if (current_engine_id == kNoBoundContext && !entries.empty()) {
        // Only context-less submitters need metadata. Preflight every range
        // against one immutable snapshot before publishing any task.
        const auto local_desc =
            metadata_->getCachedSegmentDescByID(LOCAL_SEGMENT_ID);
        const bool use_range_index = CanUseLocalBufferIndex(local_desc.get());
        engine_ids.reserve(entries.size());
        for (const auto& request : entries) {
            const int32_t engine =
                resolveLocalEngine(request, local_desc.get(), use_range_index);
            if (engine < 0) {
                return Status::Context(
                    "Cannot resolve Ascend local memory engine");
            }
            engine_ids.push_back(engine);
        }
    } else if (current_engine_id < 0) {
        return LocalEngineResolutionError(current_engine_id);
    }

    auto cur_task_size = batch_desc.task_list.size();
    batch_desc.task_list.resize(cur_task_size + entries.size());
    std::vector<Slice*> slice_list;
    slice_list.reserve(entries.size());

    auto& slice_pool = AscendSlicePool::get();
    size_t request_index = 0;
    for (auto& request : entries) {
        TransferTask& task = batch_desc.task_list[cur_task_size];
        ++cur_task_size;
        task.total_bytes = request.length;
        Slice* slice = getSliceCache().allocate();
        const int32_t engine = current_engine_id >= 0
                                   ? current_engine_id
                                   : engine_ids[request_index++];
        InitializeSlice(request, engine, &task, slice);
        if (task.slice_list.capacity() == 0) {
            slice_pool.acquireSliceList(task.slice_list);
        }
        task.slice_list.push_back(slice);
        __atomic_store_n(&task.slice_count, task.slice_count + 1,
                         __ATOMIC_RELAXED);
        slice_list.push_back(slice);
    }
    if (dispatcher_) {
        dispatcher_->enqueue(std::move(slice_list));
    }
    return Status::OK();
}

Status AscendDirectTransport::submitTransferTask(
    const std::vector<TransferTask*>& task_list) {
    const int32_t current_engine_id = ResolveCurrentEngineId(agent_mode_);
    const bool route_by_registration =
        current_engine_id == kNoBoundContext && !task_list.empty();
    const auto local_desc =
        route_by_registration
            ? metadata_->getCachedSegmentDescByID(LOCAL_SEGMENT_ID)
            : std::shared_ptr<SegmentDesc>{};
    const bool use_range_index =
        route_by_registration && CanUseLocalBufferIndex(local_desc.get());
    bool routing_failed = current_engine_id < 0 && !route_by_registration;
    std::vector<Slice*> slice_list;
    slice_list.reserve(task_list.size());

    auto& slice_pool = AscendSlicePool::get();
    for (auto index : task_list) {
        assert(index);
        auto& task = *index;
        assert(task.request);
        auto& request = *task.request;
        task.total_bytes = request.length;
        Slice* slice = getSliceCache().allocate();
        const int32_t engine =
            route_by_registration
                ? resolveLocalEngine(request, local_desc.get(), use_range_index)
                : current_engine_id;
        routing_failed |= engine < 0;
        InitializeSlice(request, engine, &task, slice);
        if (task.slice_list.capacity() == 0) {
            slice_pool.acquireSliceList(task.slice_list);
        }
        task.slice_list.push_back(slice);
        __atomic_store_n(&task.slice_count, task.slice_count + 1,
                         __ATOMIC_RELAXED);
        slice_list.push_back(slice);
    }

    if (routing_failed) {
        // MultiTransport already published these tasks. Attach every slice
        // before completing any, so rejected tasks cannot look successful.
        for (auto* slice : slice_list) slice->markFailed();
        return LocalEngineResolutionError(current_engine_id);
    }

    if (dispatcher_) {
        dispatcher_->enqueue(std::move(slice_list));
    }
    return Status::OK();
}

Status AscendDirectTransport::getTransferStatus(BatchID batch_id,
                                                size_t task_id,
                                                TransferStatus& status) {
    auto& batch_desc = *((BatchDesc*)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    if (task_id >= task_count) {
        return Status::InvalidArgument(
            "getTransportStatus invalid argument, batch id: " +
            std::to_string(batch_id));
    }
    auto& task = batch_desc.task_list[task_id];
    const uint64_t slice_count =
        __atomic_load_n(&task.slice_count, __ATOMIC_RELAXED);
    uint64_t success_slice_count =
        __atomic_load_n(&task.success_slice_count, __ATOMIC_RELAXED);
    uint64_t failed_slice_count =
        __atomic_load_n(&task.failed_slice_count, __ATOMIC_RELAXED);
    // TENT drives local-copy completion from the transport status path; do the
    // same here instead of running a per-engine completion thread. Only poll
    // when this task has not already reached a terminal slice count and only
    // reload counters if a pending local-copy engine was actually polled.
    if (success_slice_count + failed_slice_count < slice_count &&
        transfer_executor_ && transfer_executor_->pollLocalCopies()) {
        success_slice_count =
            __atomic_load_n(&task.success_slice_count, __ATOMIC_RELAXED);
        failed_slice_count =
            __atomic_load_n(&task.failed_slice_count, __ATOMIC_RELAXED);
    }
    if (success_slice_count + failed_slice_count == slice_count) {
        // Pair with Slice::markSuccess/markSuccessBatch/markFailed release
        // updates before reading transferred_bytes.
        std::atomic_thread_fence(std::memory_order_acquire);
        status.transferred_bytes =
            __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
        if (failed_slice_count) {
            status.s = TransferStatusEnum::FAILED;
        } else {
            status.s = TransferStatusEnum::COMPLETED;
        }
        if (!__atomic_load_n(&task.is_finished, __ATOMIC_RELAXED)) {
            __atomic_store_n(&task.is_finished, true, __ATOMIC_RELEASE);
        }
    } else {
        status.transferred_bytes = 0;
        status.s = TransferStatusEnum::WAITING;
    }
    return Status::OK();
}

int AscendDirectTransport::registerLocalMemory(void* addr, size_t length,
                                               const std::string& location,
                                               bool remote_accessible,
                                               bool update_metadata) {
    aclrtContext saved_ctx = nullptr;
    if (aclrtGetCurrentContext(&saved_ctx) != ACL_ERROR_NONE) {
        LOG(ERROR) << "aclrtGetCurrentContext failed, errmsg: "
                   << aclGetRecentErrMsg();
        return -1;
    }
    MAKE_GUARD(ctx_restore,
               [saved_ctx]() { (void)aclrtSetCurrentContext(saved_ctx); });

    BufferDesc buffer_desc{};
    buffer_desc.name = location;
    buffer_desc.addr = (uint64_t)addr;
    buffer_desc.length = (uint64_t)length;
    int stamp_ret = StampBufferDeviceId(buffer_desc);
    if (stamp_ret != 0) {
        return stamp_ret;
    }
    // Advertise the memfd so a peer process on this machine can map the same
    // pages and memcpy into them instead of going through ADXL. Peers that
    // cannot open the handle (different machine or PID namespace) just ignore
    // it, so publishing is unconditional.
    (void)ascend_get_shared_host_handle(addr, &buffer_desc.shm_name);

    hixl::MemType mem_type;
    int type_ret = ResolveAscendMemType(location, addr, mem_type);
    if (type_ret != 0) {
        return type_ret;
    }
    if (use_fabric_mem_ && ascend_is_direct_vmm_memory(addr, length)) {
        // Direct ACL VMM allocations bypass adxl::MallocMem and are not known
        // to HIXL's allocation bookkeeping, so they must be registered as
        // device memory. adxl::MallocMem allocations keep MEM_HOST: HIXL
        // exports them through its own host-memory path. The gate is this TE's
        // own fabric flag, not the process-wide allocation table: a co-located
        // non-fabric TE has no fabric-enabled HIXL engine, so it must keep
        // treating that memory as host.
        mem_type = hixl::MEM_DEVICE;
    }
    // hccs:device exports device memory on 2 MiB pages. HIXL RegisterMem
    // accepts an unaligned base, but the export then fails at connect time.
    // The gate is the resolved protocol and fabric mem, both captured at
    // install.
    const bool hccs_mode = !use_fabric_mem_ && hccs_device_protocol_;
    if (mem_type == hixl::MEM_DEVICE && hccs_mode && remote_accessible &&
        reinterpret_cast<uintptr_t>(addr) % kHccsDeviceMemAlignment != 0) {
        LOG(ERROR) << "Device mem addr:" << addr << ", length:" << length
                   << " is not aligned to " << kHccsDeviceMemAlignment
                   << " bytes, which hccs:device requires.";
        return ERR_INVALID_ARGUMENT;
    }

    if (pairwise_ && remote_accessible &&
        transfer_executor_->getUseBufferPool()) {
        LOG(ERROR) << "MC_ASCEND_STANDALONE_PAIRWISE/"
                      "ASCEND_STANDALONE_PAIRWISE requires "
                      "MC_ASCEND_BUFFER_POOL/ASCEND_BUFFER_POOL=0:0";
        return ERR_INVALID_ARGUMENT;
    }

    std::vector<size_t> target_engines;
    if (remote_accessible && (pairwise_ || dual_engine_) &&
        !transfer_executor_->getUseBufferPool()) {
        if (pairwise_) {
            target_engines.resize(local_engine_contexts_.size());
            std::iota(target_engines.begin(), target_engines.end(), size_t{0});
        } else {
            const int32_t primary_id = buffer_desc.device_id;
            if (primary_id < 0 || static_cast<size_t>(primary_id) >=
                                      local_engine_contexts_.size()) {
                LOG(ERROR) << "Invalid device id:" << primary_id;
                return -1;
            }
            target_engines = DualEngineIndices(static_cast<size_t>(primary_id),
                                               local_engine_contexts_.size());
        }
    }
    if (!target_engines.empty()) {
        // Register once per target engine, keeping every handle under this
        // address. Publish the existing BufferDesc format once all engines are
        // ready.
        int ret = transfer_executor_->registerMem(
            addr, length, mem_type, false, remote_accessible, target_engines);
        if (ret != 0) return ret;
        for (size_t engine_idx : target_engines) {
            buffer_desc.device_id = static_cast<int32_t>(engine_idx);
            metadata_->addLocalMemoryBuffer(buffer_desc, false);
        }
        ret = update_metadata ? metadata_->updateLocalSegmentDesc() : 0;
        if (ret != 0) {
            for (size_t i = 0; i < target_engines.size(); ++i) {
                metadata_->removeLocalMemoryBuffer(
                    addr,
                    [length](const BufferDesc& buffer) {
                        return buffer.length == length;
                    },
                    false);
            }
            (void)transfer_executor_->deregisterMem(addr);
        }
        return ret;
    }

    const int register_ret = transfer_executor_->registerMem(
        addr, length, mem_type, transfer_executor_->getUseBufferPool(),
        remote_accessible);
    if (register_ret != 0) {
        return register_ret;
    }

    const int ret =
        metadata_->addLocalMemoryBuffer(buffer_desc, update_metadata);
    if (ret == 0) {
        return 0;
    }

    LOG(ERROR) << "addLocalMemoryBuffer failed, ret: " << ret;
    const int metadata_rollback_ret = metadata_->removeLocalMemoryBuffer(
        addr,
        [&buffer_desc](const BufferDesc& candidate) {
            return candidate == buffer_desc;
        },
        update_metadata);
    if (metadata_rollback_ret != 0) {
        LOG(ERROR) << "removeLocalMemoryBuffer rollback failed, ret: "
                   << metadata_rollback_ret;
    }
    const int deregister_ret = transfer_executor_->deregisterMem(addr);
    if (deregister_ret != 0) {
        LOG(ERROR) << "deregisterMem rollback failed, ret: " << deregister_ret;
    }
    return ret;
}

int AscendDirectTransport::disconnectAllPeers() {
    if (transfer_executor_ == nullptr) {
        LOG(ERROR) << "AscendDirectTransport is not initialized";
        return -1;
    }
    return transfer_executor_->disconnectAllPeers();
}

int AscendDirectTransport::unregisterLocalMemory(void* addr,
                                                 bool update_metadata) {
    // Unregistering can run on a thread that never bound a context, such as the
    // signal handling thread that unmounts the store segments on Ctrl-C. There
    // is then nothing to put back, and deregisterMem binds the context each
    // handle was registered with regardless of what the caller has bound.
    aclrtContext saved_ctx = nullptr;
    if (aclrtGetCurrentContext(&saved_ctx) != ACL_ERROR_NONE) {
        LOG_FIRST_N(WARNING, 1)
            << "aclrtGetCurrentContext failed while unregistering memory "
               "(no ACL context on this thread), errmsg: "
            << aclGetRecentErrMsg();
        saved_ctx = nullptr;
    }
    MAKE_GUARD(ctx_restore, [saved_ctx]() {
        if (saved_ctx != nullptr) {
            (void)aclrtSetCurrentContext(saved_ctx);
        }
    });

    int ret = transfer_executor_->deregisterMem(addr);
    if (ret != 0) {
        return ret;
    }
    if (pairwise_ || dual_engine_) {
        // Multi-engine registrations share an address. Remove every record
        // before publishing, after all handles have been deregistered.
        const auto desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
        bool removed = false;
        if (desc) {
            for (const auto& buffer : desc->buffers) {
                if (buffer.addr == reinterpret_cast<uint64_t>(addr)) {
                    metadata_->removeLocalMemoryBuffer(addr, false);
                    removed = true;
                }
            }
        }
        if (removed) {
            return update_metadata ? metadata_->updateLocalSegmentDesc() : 0;
        }
    }
    (void)metadata_->removeLocalMemoryBuffer(addr, update_metadata);
    return 0;
}

int AscendDirectTransport::registerLocalMemoryBatch(
    const std::vector<Transport::BufferEntry>& buffer_list,
    const std::string& location) {
    LOG(INFO) << "AscendDirectTransport::registerLocalMemoryBatch called with "
                 "buffer count: "
              << buffer_list.size() << ", location: " << location;

    for (const auto& buffer : buffer_list) {
        int ret = registerLocalMemory(buffer.addr, buffer.length, location,
                                      true, false);
        if (ret != 0) {
            LOG(ERROR) << "Failed to register memory in batch, addr: "
                       << buffer.addr;
            return ret;
        }
    }

    // Update metadata once for the entire batch
    return metadata_->updateLocalSegmentDesc();
}

int AscendDirectTransport::unregisterLocalMemoryBatch(
    const std::vector<void*>& addr_list) {
    LOG(INFO) << "AscendDirectTransport::unregisterLocalMemoryBatch called "
                 "with addr count: "
              << addr_list.size();

    int first_error = 0;
    for (void* addr : addr_list) {
        int ret = unregisterLocalMemory(addr, false);
        if (ret != 0) {
            LOG(ERROR) << "Failed to unregister memory in batch, addr: "
                       << addr;
            if (!first_error) first_error = ret;
        }
    }

    // Update metadata once for the entire batch
    int metadata_ret = metadata_->updateLocalSegmentDesc();
    return first_error ? first_error : metadata_ret;
}
}  // namespace mooncake
