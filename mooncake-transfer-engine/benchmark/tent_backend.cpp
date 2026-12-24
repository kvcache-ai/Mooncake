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

#include "tent_backend.h"
#include "batch_submit.h"
#include "utils.h"
#include "split_output.h"
#include "char_util.h"
#include "numa_first_touch.h"

#include <atomic>
#include "tent/common/types.h"
#include "tent/runtime/platform.h"
#include "tent/runtime/topology.h"
#include "tent/runtime/transport_selector.h"

#if defined(USE_CUDA) || defined(USE_SUNRISE)
#include "cuda_alike.h"
#endif

#ifdef USE_HIP
#include <hip/hip_runtime.h>
#endif

namespace mooncake {
namespace tent {

// Parse a comma-separated list (e.g. "dram,vram") into a vector of lowercased
// seg_type names. Empty input returns an empty vector.
static std::vector<std::string> parseSegTypeMix(const std::string& mix) {
    std::vector<std::string> result;
    if (mix.empty()) return result;
    std::stringstream ss(mix);
    std::string token;
    while (std::getline(ss, token, ',')) {
        size_t b = token.find_first_not_of(" \t");
        size_t e = token.find_last_not_of(" \t");
        if (b == std::string::npos) continue;
        std::string name = token.substr(b, e - b + 1);
        for (auto& c : name) c = to_lower(c);
        result.push_back(name);
    }
    return result;
}

std::shared_ptr<Config> loadConfig() {
    auto config = std::make_shared<Config>();
    config->set("local_segment_name", XferBenchConfig::seg_name);
    config->set("metadata_type", XferBenchConfig::metadata_type);
    config->set("metadata_servers", XferBenchConfig::metadata_url_list);
    config->set("rpc_server_port", XferBenchConfig::rpc_server_port);
    config->set("transports/rdma/deadline_bw_arbitration",
                XferBenchConfig::deadline_bw_arbitration);

    // Configure transport types based on xport_type parameter
    if (!XferBenchConfig::xport_type.empty()) {
        // Map of transport names to their config keys (handle name mismatches)
        std::unordered_map<std::string, std::string> transport_map = {
            {"rdma", "rdma"},
            {"tcp", "tcp"},
            {"hp_tcp", "hp_tcp"},
            {"shm", "shm"},
            {"iouring", "io_uring"},  // Note: iouring -> io_uring
            {"gds", "gds"},
            {"mnnvl", "mnnvl"},
            {"nvlink", "nvlink"},
            {"ub", "ub"},
            {"sunrise_link", "sunrise_link"},
            {"mpcomm", "mpcomm"},
            {"fabric", "fabric"}};

        // Disable the selectable benchmark transports.
        for (const auto& entry : transport_map) {
            config->set("transports/" + entry.second + "/enable", false);
        }

        // Enable the selected benchmark transport.
        auto it = transport_map.find(XferBenchConfig::xport_type);
        if (it != transport_map.end()) {
            config->set("transports/" + it->second + "/enable", true);
        }

#ifdef USE_MLU
        auto seg_types = parseSegTypeMix(XferBenchConfig::seg_type_mix);
        if (seg_types.empty()) {
            seg_types = parseSegTypeMix(XferBenchConfig::seg_type);
        }
        if (std::find(seg_types.begin(), seg_types.end(), "vram") !=
            seg_types.end()) {
            // Network transfers of MLU memory also need local host copies.
            config->set("transports/mlu/enable", true);
        }
#endif
    }

    return config;
}

static TransportType getTransportType(const std::string& xport_type) {
    if (xport_type == "rdma") return RDMA;
    if (xport_type == "shm") return SHM;
    if (xport_type == "gds") return GDS;
    if (xport_type == "mnnvl") return MNNVL;
    if (xport_type == "nvlink") return NVLINK;
    if (xport_type == "tcp") return TCP;
    if (xport_type == "iouring") return IOURING;
    if (xport_type == "ub") return UB;
    if (xport_type == "sunrise_link") return SUNRISE_LINK;
    if (xport_type == "mpcomm") return MPCOMM;
    if (xport_type == "hp_tcp") return HP_TCP;
    if (xport_type == "fabric") return FABRIC;
    return UNSPEC;
}

static IntentType getIntentType(const std::string& intent_type) {
    std::string normalized_intent = intent_type;
    for (auto& c : normalized_intent) c = to_lower(c);

    static const std::unordered_map<std::string, IntentType> kIntentTypes = {
        {"unspec", IntentType::INTENT_UNSPEC},
        {"intent_unspec", IntentType::INTENT_UNSPEC},
        {"foreground_get", IntentType::FOREGROUND_GET},
        {"background_prefetch", IntentType::BACKGROUND_PREFETCH},
        {"migration", IntentType::MIGRATION},
        {"checkpoint", IntentType::CHECKPOINT},
        {"weight_loading", IntentType::WEIGHT_LOADING},
        {"staging_internal", IntentType::STAGING_INTERNAL},
    };
    auto it = kIntentTypes.find(normalized_intent);
    LOG_ASSERT(it != kIntentTypes.end())
        << "Invalid --tent_intent_type=" << intent_type;
    return it->second;
}

// Resolve the device prefix and the device indices to allocate one buffer
// on each for a single seg_type. Returns 0 on success, -1 on failure.
static int resolveSegTypeParams(const std::string& seg_type,
                                std::string& device_prefix,
                                std::vector<int>& indices) {
    indices.clear();
    int start_idx = 0, num_buffers = 0;
    if (seg_type == "DRAM" || seg_type == "dram") {
        device_prefix = "cpu";
        std::string error;
        if (!XferBenchConfig::resolveDramNumaNodes(indices, error)) {
            LOG(ERROR) << error;
            return -1;
        }
        if (XferBenchConfig::local_numa_id >= 0)
            LOG(INFO) << "TENT DRAM allocation restricted to cpu:"
                      << indices.front();
        return 0;
#if defined(USE_CUDA) || defined(USE_SUNRISE)
    } else if (seg_type == "VRAM" || seg_type == "vram") {
        device_prefix = "cuda";
        int gpu_count = 0;
        auto err = cudaGetDeviceCount(&gpu_count);
        LOG_ASSERT(err == cudaSuccess && gpu_count > 0)
            << "cudaGetDeviceCount failed: " << cudaGetErrorString(err);
        start_idx = 0;
        num_buffers = gpu_count;
        if (XferBenchConfig::local_gpu_id != -1) {
            start_idx = XferBenchConfig::local_gpu_id;
            num_buffers = 1;
            LOG_ASSERT(start_idx >= 0 && start_idx < gpu_count)
                << "local_gpu_id " << start_idx << " out of range [0, "
                << gpu_count << ")";
        }
#elif defined(USE_HIP)
    } else if (seg_type == "VRAM" || seg_type == "vram") {
        device_prefix = "hip";
        int gpu_count = 0;
        hipGetDeviceCount(&gpu_count);
        start_idx = 0;
        num_buffers = gpu_count;
        if (XferBenchConfig::local_gpu_id != -1) {
            start_idx = XferBenchConfig::local_gpu_id;
            num_buffers = 1;
            LOG_ASSERT(start_idx >= 0 && start_idx < gpu_count)
                << "local_gpu_id " << start_idx << " out of range [0, "
                << gpu_count << ")";
        }
#elif defined(USE_MLU)
    } else if (seg_type == "VRAM" || seg_type == "vram") {
        device_prefix = "mlu";
        unsigned int device_count = 0;
        auto err = cnrtGetDeviceCount(&device_count);
        LOG_ASSERT(err == cnrtSuccess)
            << "cnrtGetDeviceCount failed: " << cnrtGetErrorStr(err);
        LOG_ASSERT(device_count > 0) << "No MLU devices are visible";
        start_idx = 0;
        num_buffers = device_count;
        if (XferBenchConfig::local_gpu_id != -1) {
            start_idx = XferBenchConfig::local_gpu_id;
            num_buffers = 1;
            LOG_ASSERT(start_idx >= 0 &&
                       static_cast<unsigned int>(start_idx) < device_count)
                << "local_gpu_id " << start_idx << " out of range [0, "
                << device_count << ")";
        }
#elif defined(USE_XPU)
    } else if (seg_type == "VRAM" || seg_type == "vram") {
        // XpuPlatform::probe lists one "xpu:N" memory node per device, in the
        // same order XpuPlatform::allocate resolves "xpu:N".
        device_prefix = "xpu";
        std::vector<Topology::NicEntry> nics;
        std::vector<Topology::MemEntry> mems;
        CHECK_FAIL(Platform::getLoader().probe(nics, mems));
        int gpu_count = 0;
        for (const auto& mem : mems) {
            if (LocationParser(mem.name).type() == "xpu") ++gpu_count;
        }
        LOG_ASSERT(gpu_count > 0) << "No XPU devices are visible";
        start_idx = 0;
        num_buffers = gpu_count;
        if (XferBenchConfig::local_gpu_id != -1) {
            start_idx = XferBenchConfig::local_gpu_id;
            num_buffers = 1;
            LOG_ASSERT(start_idx >= 0 && start_idx < gpu_count)
                << "local_gpu_id " << start_idx << " out of range [0, "
                << gpu_count << ")";
        }
#endif
    } else {
        LOG(ERROR) << "Unknown seg_type: " << seg_type;
        return -1;
    }
    for (int i = 0; i < num_buffers; ++i) indices.push_back(start_idx + i);
    return 0;
}

int TENTBenchRunner::allocateBuffers() {
    const auto total_buffer_size = XferBenchConfig::total_buffer_size;
    const auto& xport_type = XferBenchConfig::xport_type;

    // Determine the list of seg_types to allocate. --seg_type_mix wins over
    // --seg_type when set; otherwise fall back to --seg_type (single type).
    seg_type_mix_ = parseSegTypeMix(XferBenchConfig::seg_type_mix);
    std::vector<std::string> seg_types;
    if (!seg_type_mix_.empty()) {
        seg_types = seg_type_mix_;
    } else {
        std::string s = XferBenchConfig::seg_type;
        for (auto& c : s) c = to_lower(c);
        seg_types.push_back(s);
    }

    pinned_buffer_list_.clear();
    pinned_buffer_seg_type_.clear();
    uint64_t alloc_ns = 0, reg_ns = 0;
    uint64_t total_bytes = 0;

    for (const auto& seg_type : seg_types) {
        std::string device_prefix;
        std::vector<int> indices;
        if (resolveSegTypeParams(seg_type, device_prefix, indices) != 0) {
            return -1;
        }

        for (int idx : indices) {
            auto location = device_prefix + ":" + std::to_string(idx);
            MemoryOptions options;
            options.location = location;
            if (!xport_type.empty()) {
                // Use the allocator requested by --xport_type.
                options.type = getTransportType(xport_type);
            } else if (!seg_type_mix_.empty()) {
                // Multi-transport mode (--seg_type_mix set, transports
                // enabled via MC_TENT_CONF). Pick the allocate transport
                // based on seg_type so the right transport-specific allocator
                // runs (e.g. SHM sets shm_path, NVLink sets up GPU memory
                // handle). registerLocalMemory below then resets options.type
                // to UNSPEC so the buffer registers to ALL enabled transports,
                // not just this one. MLU and XPU have no NVLink transport.
                const bool no_nvlink =
                    device_prefix == "mlu" || device_prefix == "xpu";
                options.type =
                    (seg_type == "vram") ? (no_nvlink ? UNSPEC : NVLINK) : SHM;
            }
            // else: single-seg_type fallback (--seg_type without
            // --seg_type_mix, no --xport_type). Leave options.type as UNSPEC
            // so the engine picks the default transport (original behavior).

            auto t0 = getCurrentTimeInNano();
            void* buf = nullptr;
            CHECK_FAIL(
                engine_->allocateLocalMemory(&buf, total_buffer_size, options));
            if (XferBenchConfig::cold_path && device_prefix == "cpu") {
                CpuAffinityGuard guard(idx);
                firstTouchPages(buf, total_buffer_size);
            }
            pinned_buffer_list_.push_back(buf);
            pinned_buffer_seg_type_.push_back(seg_type);
            auto t1 = getCurrentTimeInNano();

#ifdef USE_SUNRISE
            if (seg_type == "vram") {
                auto err = cudaSetDevice(idx);
                CHECK_FAIL(err == cudaSuccess
                               ? Status::OK()
                               : Status::InternalError("Failed to set Sunrise "
                                                       "device before "
                                                       "registerLocalMemory"));
            }
#endif
            // Mixed-mode buffers must be registered with all enabled
            // transports.
            if (xport_type.empty() && !seg_type_mix_.empty()) {
                options.type = UNSPEC;
            }
            // Explicit --xport_type on MLU also enables MluTransport in
            // loadConfig() for host staging; register with both transports.
            if (!xport_type.empty() && device_prefix == "mlu") {
                options.type = UNSPEC;
            }
            CHECK_FAIL(
                engine_->registerLocalMemory(buf, total_buffer_size, options));
            auto t2 = getCurrentTimeInNano();

            alloc_ns += (t1 - t0);
            reg_ns += (t2 - t1);
            total_bytes += total_buffer_size;
        }
    }

    recordColdPhaseNs("alloc_us", alloc_ns);
    recordColdPhaseNs("register_us", reg_ns);
    LOG(INFO) << "Allocated " << total_bytes << " bytes across "
              << pinned_buffer_list_.size() << " buffers (" << seg_types.size()
              << " seg_types) in " << alloc_ns / 1e6 << " ms, registered in "
              << reg_ns / 1e6 << " ms";
    return 0;
}

int TENTBenchRunner::freeBuffers() {
    const uint64_t abandoned = abandoned_batches_.load();
    if (abandoned != 0) {
        // A transport may still copy into these buffers; releasing them
        // would turn a stopped run into a use-after-free. The process is
        // exiting, so leaving them allocated costs nothing.
        LOG(WARNING) << abandoned
                     << " transfer batch(es) were still in flight when the "
                        "run stopped; leaving the engine and local buffers "
                        "allocated";
        pinned_buffer_list_.clear();
        return 0;
    }
    auto total_buffer_size = XferBenchConfig::total_buffer_size;
    uint64_t unregister_ns = 0, free_ns = 0;
    for (size_t i = 0; i < pinned_buffer_list_.size(); ++i) {
        const uint64_t t0 = getCurrentTimeInNano();
        CHECK_FAIL(engine_->unregisterLocalMemory(pinned_buffer_list_[i],
                                                  total_buffer_size));
        const uint64_t t1 = getCurrentTimeInNano();
        CHECK_FAIL(engine_->freeLocalMemory(pinned_buffer_list_[i]));
        unregister_ns += t1 - t0;
        free_ns += getCurrentTimeInNano() - t1;
    }
    recordColdPhaseNs("unregister_us", unregister_ns);
    recordColdPhaseNs("free_us", free_ns);
    pinned_buffer_list_.clear();
    return 0;
}

TENTBenchRunner::TENTBenchRunner() {
    const uint64_t init_start_ns = getCurrentTimeInNano();
    engine_ = std::make_unique<TransferEngine>(loadConfig());
    recordColdPhaseNs("engine_init_us", getCurrentTimeInNano() - init_start_ns);
    transport_hint_ = parseTransportType(XferBenchConfig::tent_transport_hint);
    intent_type_ = getIntentType(XferBenchConfig::tent_intent_type);
    LOG_ASSERT(allocateBuffers() == 0)
        << "Failed to allocate benchmark buffers";
}

TENTBenchRunner::~TENTBenchRunner() {
    freeBuffers();
    if (abandoned_batches_.load() != 0) {
        // The default Transport::quiesce() does not drain outstanding work.
        // Keep the engine's registrations, batches and transport state alive
        // alongside the buffers until process exit.
        (void)engine_.release();
    }
}

int TENTBenchRunner::runTarget() {
    while (!stopRequested()) sleep(1);
    return 0;
}

int TENTBenchRunner::startInitiator(int num_threads) {
    auto names = splitCommaSeparated(XferBenchConfig::target_seg_name);
    if (names.empty()) {
        LOG(ERROR) << "No target segment name specified";
        return -1;
    }
    target_handles_.clear();
    target_infos_.clear();
    target_handles_.reserve(names.size());
    target_infos_.reserve(names.size());
    const uint64_t open_start_ns = getCurrentTimeInNano();
    for (const auto& name : names) {
        SegmentID handle = 0;
        CHECK_FAIL(engine_->openSegment(handle, name));
        SegmentInfo info;
        CHECK_FAIL(engine_->getSegmentInfo(handle, info));
        std::sort(
            info.buffers.begin(), info.buffers.end(),
            [](const SegmentInfo::Buffer& a, const SegmentInfo::Buffer& b) {
                return a.location < b.location;
            });
        target_handles_.push_back(handle);
        target_infos_.push_back(std::move(info));
    }
    recordColdPhaseNs("open_segment_us",
                      getCurrentTimeInNano() - open_start_ns);
    LOG(INFO) << "Opened " << target_handles_.size() << " target segments";
    startWorkers(num_threads);
    return 0;
}

static inline int getNumaNodeFromPciDevice(const std::string& pci_bdf) {
    std::string sysfs_path = "/sys/bus/pci/devices/" + pci_bdf + "/numa_node";
    std::ifstream numa_file(sysfs_path);
    if (!numa_file.is_open()) return -1;
    int numa_node = -1;
    numa_file >> numa_node;
    if (numa_file.fail()) return -1;
    return numa_node;
}

#if defined(USE_CUDA) || defined(USE_SUNRISE)
static inline int getGpuDeviceNumaID(int gpu_id) {
    char pci_bus_id[20];
    auto err = cudaDeviceGetPCIBusId(pci_bus_id, sizeof(pci_bus_id), gpu_id);
    if (err != cudaSuccess) {
        LOG(WARNING) << "cudaDeviceGetPCIBusId: " << cudaGetErrorString(err);
        return 0;
    }
    for (char* ch = pci_bus_id; (*ch = to_lower(*ch)); ch++);
    return getNumaNodeFromPciDevice(pci_bus_id);
}
#elif defined(USE_HIP)
static inline int getGpuDeviceNumaID(int gpu_id) {
    hipDeviceProp_t prop;
    if (hipGetDeviceProperties(&prop, gpu_id) != hipSuccess) return 0;
    char pci_bus_id[20];
    snprintf(pci_bus_id, sizeof(pci_bus_id), "%04x:%02x:%02x.0",
             prop.pciDomainID, prop.pciBusID, prop.pciDeviceID);
    return getNumaNodeFromPciDevice(pci_bus_id);
}
#elif defined(USE_MLU)
static inline int getGpuDeviceNumaID(int gpu_id) {
    char pci_bus_id[32] = {};
    auto err = cnrtDeviceGetPCIBusId(pci_bus_id, sizeof(pci_bus_id), gpu_id);
    if (err != cnrtSuccess) {
        LOG(WARNING) << "cnrtDeviceGetPCIBusId: " << cnrtGetErrorStr(err);
        return -1;
    }
    for (char* ch = pci_bus_id; (*ch = to_lower(*ch)); ch++);
    return getNumaNodeFromPciDevice(pci_bus_id);
}
#else
static inline int getGpuDeviceNumaID(int gpu_id) { return 0; }
#endif

void TENTBenchRunner::pinThread(int thread_id) {
#ifdef USE_SUNRISE
    if (XferBenchConfig::seg_type == "VRAM" && !pinned_buffer_list_.empty()) {
        int base_gpu = std::max(0, XferBenchConfig::local_gpu_id);
        int device_id =
            base_gpu +
            (thread_id % static_cast<int>(pinned_buffer_list_.size()));
        auto err = cudaSetDevice(device_id);
        LOG_ASSERT(err == cudaSuccess)
            << "cudaSetDevice failed before getLocation: "
            << cudaGetErrorString(err) << " device_id=" << device_id;
        bindToSocket(getGpuDeviceNumaID(device_id));
        return;
    }
#endif
    // The layout is validated before the run, so a missing region only means
    // there is nothing to pin this worker to.
    const auto base = getLocalBufferBase(thread_id, 0);
    if (!base) return;
    const uint64_t addr = *base;
    auto result = Platform::getLoader().getLocation((void*)addr, 1);
    if (result.empty()) return;
    LocationParser location(result[0].location);
    if (location.type() == "cpu") {
        auto socket_id = location.index();
        bindToSocket(socket_id);
    } else if (location.type() == "cuda" || location.type() == "mlu" ||
               isAmdGpuLocationType(location.type())) {
        auto device_id = location.index();
        auto socket_id = getGpuDeviceNumaID(device_id);
        bindToSocket(socket_id);
    }
}

Status TENTBenchRunner::waitForBatch(BatchID batch_id, TransferStatus& status,
                                     uint64_t& polls) {
    while (true) {
        auto polled = engine_->getTransferStatus(batch_id, status);
        ++polls;
        if (!polled.ok()) {
            // The batch state is unknown, so treat it as still in flight.
            abandoned_batches_.fetch_add(1);
            return polled;
        }
        if (status.s != TransferStatusEnum::PENDING &&
            status.s != TransferStatusEnum::INITIAL) {
            return Status::OK();
        }
        if (running()) continue;
        if (stopDrainExpired(getCurrentTimeInNano())) {
            abandoned_batches_.fetch_add(1);
            status.s = TransferStatusEnum::PENDING;
            return Status::OK();
        }
    }
}

std::vector<Request> TENTBenchRunner::buildRequests(
    uint64_t local_addr, uint64_t target_id, uint64_t target_addr,
    uint64_t block_size, OpCode opcode, uint64_t deadline_ns,
    IntentType intent_type, const uint64_t* block_offsets, size_t begin,
    size_t end) {
    std::vector<Request> requests;
    requests.reserve(end - begin);
    for (uint64_t i = begin; i < end; ++i) {
        const uint64_t offset =
            block_offsets ? block_offsets[i] : block_size * i;
        Request entry;
        entry.opcode = opcode == READ ? Request::READ : Request::WRITE;
        entry.length = block_size;
        entry.source = (void*)(local_addr + offset);
        entry.target_id = target_id;
        entry.target_offset = target_addr + offset;
        entry.transport_hint = transport_hint_;
        entry.deadline_ns = deadline_ns;
        entry.intent_type = intent_type == IntentType::INTENT_UNSPEC
                                ? intent_type_
                                : intent_type;
        requests.emplace_back(entry);
    }
    return requests;
}

double TENTBenchRunner::runSingleTransfer(
    uint64_t local_addr, uint64_t target_id, uint64_t target_addr,
    uint64_t block_size, uint64_t batch_size, OpCode opcode,
    uint64_t deadline_ns, IntentType intent_type,
    const uint64_t* block_offsets) {
    if (!running()) return -1.0;

    auto abortTransfer = [&](const char* why) {
        LOG(ERROR) << why;
        noteTransferFailed();
        return -1.0;
    };

    XferBenchTimer parent_timer;
    auto build = [&](size_t begin, size_t end) {
        return buildRequests(local_addr, target_id, target_addr, block_size,
                             opcode, deadline_ns, intent_type, block_offsets,
                             begin, end);
    };
    if (!XferBenchConfig::notifi) {
        std::vector<uint8_t> states(batch_size);
        mooncake::BatchTransferInfo info;
        auto parallel_result = engine_->tryParallelBatchTransfer(
            target_id, batch_size, build,
            std::chrono::steady_clock::now() + std::chrono::seconds(30), states,
            &info);
        if (parallel_result) {
            if (!parallel_result->ok() ||
                !info.allCompleted(states, COMPLETED)) {
                // Ordinary free may defer cleanup while transport work still
                // owns the payload. Preserve engine and buffers at exit.
                abandoned_batches_.fetch_add(1);
                LOG(ERROR) << "Parallel batch transfer failed: "
                           << parallel_result->ToString();
                return abortTransfer("Parallel batch transfer failed");
            }
            return static_cast<double>(parent_timer.lap_ns(false)) /
                   kNanosecondsPerMicrosecond;
        }
    }
    auto pending = startTransfer(local_addr, target_id, target_addr, block_size,
                                 batch_size, opcode, deadline_ns, intent_type,
                                 block_offsets);
    if (!pending) return -1.0;
    return finishTransfer(*pending);
}

std::optional<PendingTransfer> TENTBenchRunner::startTransfer(
    uint64_t local_addr, uint64_t target_id, uint64_t target_addr,
    uint64_t block_size, uint64_t batch_size, OpCode opcode,
    uint64_t deadline_ns, IntentType intent_type,
    const uint64_t* block_offsets) {
    if (!running()) return std::nullopt;
    PendingTransfer pending;
    pending.block_size = block_size;
    pending.batch_size = batch_size;
    auto batch_id = engine_->allocateBatch(batch_size);
    if (!batch_id) {
        LOG(ERROR) << "Failed to allocate transfer batch";
        noteTransferFailed();
        return std::nullopt;
    }
    pending.batch_id = batch_id;
    auto requests =
        buildRequests(local_addr, target_id, target_addr, block_size, opcode,
                      deadline_ns, intent_type, block_offsets, 0, batch_size);
    pending.timer.reset();
    Status submitted;
    if (XferBenchConfig::notifi) {
        Notification notifi{"benchmark", std::to_string(target_addr)};
        submitted = engine_->submitTransfer(batch_id, requests, notifi);
    } else {
        submitted = engine_->submitTransfer(batch_id, requests);
    }
    if (!submitted.ok()) {
        LOG(ERROR) << "Failed to submit transfer: " << submitted.ToString();
        noteTransferFailed();
        (void)engine_->freeBatch(batch_id);
        return std::nullopt;
    }
    if (splitOutputEnabled()) pending.submit_ns = pending.timer.lap_ns(false);
    return pending;
}

double TENTBenchRunner::finishTransfer(PendingTransfer& pending) {
    const BatchID batch_id = pending.batch_id;
    auto finish = [&](double duration) {
        (void)engine_->freeBatch(batch_id);
        return duration;
    };
    uint64_t polls = 0;
    TransferStatus overall_status;
    auto polled = waitForBatch(batch_id, overall_status, polls);
    if (!polled.ok()) {
        LOG(ERROR) << "Failed to poll transfer: " << polled.ToString();
        noteTransferFailed();
        return finish(-1.0);
    }
    if (overall_status.s == TransferStatusEnum::COMPLETED) {
        // End the transfer sample before split logging and batch cleanup.
        const uint64_t total_ns = pending.timer.lap_ns(false);
        if (splitOutputEnabled()) {
            logSplitXfer({pending.block_size, pending.batch_size, splitWarmup(),
                          pending.submit_ns, total_ns - pending.submit_ns,
                          polls});
        }
        return finish(static_cast<double>(total_ns) /
                      kNanosecondsPerMicrosecond);
    }
    if (overall_status.s == TransferStatusEnum::PENDING) {
        return finish(-1.0);  // stopped and abandoned
    }
    LOG(ERROR) << "Failed transfer detected";
    noteTransferFailed();
    return finish(-1.0);
}

}  // namespace tent
}  // namespace mooncake
