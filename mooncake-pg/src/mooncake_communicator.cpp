#include <mooncake_communicator.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <future>
#include <limits>
#include <string_view>
#include <utility>

#include <glog/logging.h>

#include "common.h"
#include "config.h"
#include "error_types.h"
#include "control_plane/collective_algorithm_policy.h"
#include "gpu_runtime.h"
#include "memory_location.h"
#include "pg_host_ip_resolve.h"
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
#include "device_comm/device_collective/device_collective.h"
#include "device_comm/device_collective/device_collective_workspace.h"
#include "device_comm/device_collective/strong_stream.h"
#endif

namespace mooncake {
namespace {

// A non-zero operation size is required to ensure that the worker creates a
// task for the barrier.
constexpr size_t kBarrierDummySize = 1;

PGResult<void> ApplyResolvedHostIp(std::string& host_ip) {
    auto resolved = MaybeResolveRoutableHostIpFromEnv(host_ip);
    if (resolved.outcome == HostIpResolveOutcome::FailFast) {
        return makePGError(PGErrorCode::InvalidArgument,
                           std::move(resolved.error_message));
    }
    host_ip = std::move(resolved.host_ip);
    return {};
}
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
constexpr size_t kDefaultDeviceCollectiveBufferSize =
    32ull * 1024 * 1024;  // 32 MiB
constexpr size_t kDefaultCommunicatorResourceReserve =
    64ull * 1024 * 1024;  // 64 MiB

// Only remotely published resources occupy the eager peer-accessible region.
// DTS allocates the local staging region lazily if a selected route needs one.
constexpr size_t kDefaultPeerAccessibleCapacity =
    kDefaultDeviceCollectiveBufferSize + kDefaultCommunicatorResourceReserve;
constexpr size_t kDefaultLocalStagingCapacity =
    kDefaultDeviceCollectiveBufferSize;

PGResult<void> applyRouteDisableEnvironment(const char* variable,
                                            bool& enabled) {
    const char* raw_value = std::getenv(variable);
    if (!raw_value) return {};

    const std::string_view value(raw_value);
    PG_VALIDATE_ARG(value == "0" || value == "1",
                    std::string(variable) + " must be 0 or 1");
    enabled = value == "0";
    return {};
}

PGResult<DeviceRouteConfig> loadDeviceRouteConfigFromEnvironment() {
    DeviceRouteConfig config;
    PG_TRY(applyRouteDisableEnvironment("MOONCAKE_PG_DISABLE_P2P_ROUTE",
                                        config.p2p.enabled));
    PG_TRY(applyRouteDisableEnvironment("MOONCAKE_PG_DISABLE_RDMA_ROUTE",
                                        config.rdma.enabled));
    PG_TRY(applyRouteDisableEnvironment("MOONCAKE_PG_DISABLE_NCCL_DEVICE_ROUTE",
                                        config.nccl_device.enabled));
    PG_TRY(applyRouteDisableEnvironment("MOONCAKE_PG_DISABLE_HOST_PROXY_ROUTE",
                                        config.host_proxy.enabled));
    return config;
}
#endif

PGResult<std::optional<DeviceAllReduceAlgorithm>>
loadCollectiveAlgorithmFromEnvironment() {
    const char* raw_value = std::getenv("MOONCAKE_PG_COLLECTIVE_ALGORITHM");
    return parseCollectiveAlgorithm(raw_value ? std::string_view(raw_value)
                                              : std::string_view("auto"));
}

PGResult<void> applyLocalSyncEnvironment(bool& enabled) {
    const char* raw_value = std::getenv("MOONCAKE_PG_LOCAL_SYNC");
    if (!raw_value) return {};

    const std::string_view value(raw_value);
    PG_VALIDATE_ARG(value == "on" || value == "off",
                    "MOONCAKE_PG_LOCAL_SYNC must be 'on' or 'off'");
    enabled = value == "on";
    // Forced TCP v1 reports completion on socket submission. A local flag
    // could overtake the payload before the receiver has applied it.
    const char* tcp_proto = std::getenv("MC_TCP_PROTO");
    if (enabled && tcp_proto && std::string_view(tcp_proto) == "1") {
        LOG(WARNING) << "[PG] MC_TCP_PROTO=1 does not acknowledge writes; "
                        "collective flags use Transfer Engine";
        enabled = false;
    }
    return {};
}

#if defined(USE_CUDA)
PGResult<void> applyNvlinkCopyEnvironment(bool& enabled, bool& nvlink_only) {
    const char* raw_value = std::getenv("MOONCAKE_PG_NVLINK_COPY");
    if (!raw_value) return {};

    const std::string_view value(raw_value);
    PG_VALIDATE_ARG(value == "auto" || value == "on" || value == "off",
                    "MOONCAKE_PG_NVLINK_COPY must be 'auto', 'on', or 'off'");
    enabled = value != "off";
    nvlink_only = value == "auto";
    return {};
}
#endif

void copyDeviceToDevice(void* dst, const void* src, size_t bytes,
                        cudaStream_t stream) {
    PG_ASSERT_CUDA(
        cudaMemcpyAsync(dst, src, bytes, cudaMemcpyDeviceToDevice, stream));
}

PGResult<void> checkBuffer(const void* buffer, size_t bytes, const char* name) {
    PG_VALIDATE_ARG(buffer || bytes == 0, std::string(name) + " is null");
    return {};
}

PGResult<void> checkRoot(int root, int max_group_size, const char* operation) {
    PG_VALIDATE_ARG(root >= 0 && root < max_group_size,
                    std::string(operation) + " root is out of range");
    return {};
}

PGResult<void> checkP2PPeer(const TransferGroupMeta& meta, int peer,
                            int max_group_size, const char* operation) {
    PG_VALIDATE_ARG(peer >= 0 && peer < max_group_size,
                    std::string(operation) + " peer is out of range");
    // P2P may target inactive members, but reserved extension slots are not
    // valid targets until they have an assigned global-rank mapping.
    PG_VALIDATE_ARG(
        meta.rank_order[peer] != kInvalidGlobalRank,
        std::string(operation) + " peer is not assigned in this group");
    return {};
}

PGResult<size_t> getByteCount(size_t count, DataType datatype) {
    switch (datatype) {
        case DataType::Int8:
        case DataType::Uint8:
        case DataType::Int16:
        case DataType::Uint16:
        case DataType::Int32:
        case DataType::Uint32:
        case DataType::Int64:
        case DataType::Uint64:
        case DataType::Float16:
        case DataType::Float32:
        case DataType::Float64:
        case DataType::Bfloat16:
        case DataType::Bool:
        case DataType::Float8e4m3fn:
        case DataType::Float8e5m2:
        case DataType::Float8e4m3fnuz:
        case DataType::Float8e5m2fnuz:
        case DataType::Float8e8m0fnu:
            break;
        default:
            return makePGError(PGErrorCode::InvalidArgument,
                               "unsupported Mooncake PG datatype");
    }

    const size_t element_size = elementSize(datatype);
    PG_VALIDATE_ARG(count <= std::numeric_limits<size_t>::max() / element_size,
                    "element count overflows size_t");
    return count * element_size;
}

PGResult<void> checkReduction(DataType datatype, ReduceOp op, bool is_cpu) {
    switch (op) {
        case ReduceOp::Sum:
        case ReduceOp::Product:
        case ReduceOp::Min:
        case ReduceOp::Max:
            break;
        case ReduceOp::Avg:
            return makePGError(PGErrorCode::NotSupported,
                               "average reduction is not supported");
        default:
            return makePGError(PGErrorCode::NotSupported,
                               "reduction operation is not supported");
    }

    switch (datatype) {
        case DataType::Uint8:
        case DataType::Int8:
        case DataType::Int16:
        case DataType::Int32:
        case DataType::Int64:
        case DataType::Float32:
        case DataType::Float64:
        case DataType::Bool:
            break;
        case DataType::Float16:
        case DataType::Bfloat16:
            if (!is_cpu) break;
            [[fallthrough]];
        default:
            return makePGError(PGErrorCode::NotSupported,
                               "reduction datatype is not supported");
    }

    return {};
}

// Cap coalesced host memcpy below glibc's non-temporal streaming threshold so
// multi-MiB staging keeps temporal L2/L3 cache locality.
constexpr size_t kMaxCoalescedCpuMemcpyBytes = 256 * 1024;
#ifdef USE_CUDA
// CUDA caps cudaMemcpy2DAsync pitches at cudaDeviceProp::memPitch (2 GiB - 1).
constexpr size_t kMaxCudaMemcpy2DPitch =
    static_cast<size_t>(std::numeric_limits<int32_t>::max());
#endif

void copyPeerSlicesCpu(void* dst, size_t dst_pitch, const void* src,
                       size_t src_pitch, size_t slice_bytes, int active_size,
                       const bool* active_ranks) {
    if (slice_bytes == 0 || active_size <= 0) return;

    auto* dst_bytes = static_cast<char*>(dst);
    const auto* src_bytes = static_cast<const char*>(src);
    int peer = 0;
    while (peer < active_size) {
        while (peer < active_size && active_ranks && !active_ranks[peer]) {
            ++peer;
        }
        if (peer >= active_size) break;

        const int run_start = peer;
        while (peer < active_size && (!active_ranks || active_ranks[peer])) {
            ++peer;
        }
        const size_t start = static_cast<size_t>(run_start);
        const size_t run_len = static_cast<size_t>(peer - run_start);
        if (dst_pitch == slice_bytes && src_pitch == slice_bytes &&
            run_len <= kMaxCoalescedCpuMemcpyBytes / slice_bytes) {
            std::memcpy(dst_bytes + start * slice_bytes,
                        src_bytes + start * slice_bytes, run_len * slice_bytes);
        } else {
            for (int r = run_start; r < peer; ++r) {
                const size_t idx = static_cast<size_t>(r);
                std::memcpy(dst_bytes + idx * dst_pitch,
                            src_bytes + idx * src_pitch, slice_bytes);
            }
        }
    }
}

void copyPeerSlicesDevice(void* dst, size_t dst_pitch, const void* src,
                          size_t src_pitch, size_t slice_bytes, int active_size,
                          const bool* active_ranks, cudaStream_t stream) {
    if (slice_bytes == 0 || active_size <= 0) return;

    // During stream capture, recorded copy nodes replay across later
    // membership changes without re-running this host callback. Copy the full
    // [0, active_size) slot range so ranks inactive at capture time and
    // recovered before replay are not dropped.
    if (active_ranks) {
        cudaStreamCaptureStatus capture_status = cudaStreamCaptureStatusNone;
        PG_ASSERT_CUDA(cudaStreamIsCapturing(stream, &capture_status));
        if (capture_status != cudaStreamCaptureStatusNone) {
            active_ranks = nullptr;
        }
    }

    auto* dst_bytes = static_cast<char*>(dst);
    const auto* src_bytes = static_cast<const char*>(src);
    int peer = 0;
    while (peer < active_size) {
        while (peer < active_size && active_ranks && !active_ranks[peer]) {
            ++peer;
        }
        if (peer >= active_size) break;

        const int run_start = peer;
        while (peer < active_size && (!active_ranks || active_ranks[peer])) {
            ++peer;
        }
        const size_t start = static_cast<size_t>(run_start);
        const size_t run_len = static_cast<size_t>(peer - run_start);
        if (dst_pitch == slice_bytes && src_pitch == slice_bytes) {
            copyDeviceToDevice(dst_bytes + start * slice_bytes,
                               src_bytes + start * slice_bytes,
                               run_len * slice_bytes, stream);
        } else if (run_len == 1) {
            copyDeviceToDevice(dst_bytes + start * dst_pitch,
                               src_bytes + start * src_pitch, slice_bytes,
                               stream);
        } else {
#ifdef USE_CUDA
            if (dst_pitch <= kMaxCudaMemcpy2DPitch &&
                src_pitch <= kMaxCudaMemcpy2DPitch) {
                PG_ASSERT_CUDA(cudaMemcpy2DAsync(
                    dst_bytes + start * dst_pitch, dst_pitch,
                    src_bytes + start * src_pitch, src_pitch, slice_bytes,
                    run_len, cudaMemcpyDeviceToDevice, stream));
                continue;
            }
#endif
            for (int r = run_start; r < peer; ++r) {
                const size_t idx = static_cast<size_t>(r);
                copyDeviceToDevice(dst_bytes + idx * dst_pitch,
                                   src_bytes + idx * src_pitch, slice_bytes,
                                   stream);
            }
        }
    }
}

}  // namespace

MooncakePGContext::MooncakePGContext() = default;

MooncakePGContext::~MooncakePGContext() {
    try {
        auto result = shutdown();
        if (!result.has_value()) {
            LOG(ERROR)
                << "Mooncake PG context shutdown failed during destruction: "
                << result.error().message;
        }
    } catch (const std::exception& error) {
        LOG(ERROR) << "Mooncake PG context shutdown failed during destruction: "
                   << error.what();
    } catch (...) {
        LOG(ERROR) << "Mooncake PG context shutdown failed during destruction";
    }
}

PGResult<void> MooncakePGContext::checkRunning() const {
    PG_VALIDATE_STATE(!shutdown_requested_,
                      "Mooncake PG context is shutting down");
    return {};
}

PGResult<void> MooncakePGContext::initialize(int rank, int world_size) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    PG_TRY(checkRunning());
    PG_VALIDATE_ARG(world_size > 0 && world_size <= kMaxNumRanks,
                    "max_world_size is outside the supported range");
    PG_VALIDATE_ARG(rank >= 0 && rank < world_size,
                    "global rank is outside the process world");
    if (initialized_) {
        PG_VALIDATE_STATE(
            global_rank == rank && max_world_size == world_size,
            "Mooncake process context was initialized with a different rank "
            "or world size");
        return {};
    }

#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    PG_TRY(auto route_config, loadDeviceRouteConfigFromEnvironment());
    route_config.rdma.device_filter = device_filters_;
#endif

    // Ordering constraint: AgentHost::start() sends registerAgent immediately,
    // which includes LinkManager's localServerName() and getWarmupRecvAddr().
    // These must be non-empty, so the engine and LinkManager must be
    // initialized before connectCoordinator starts the AgentHost.
    if (!engine_initialized) {
#ifdef USE_MACA
        PG_VALIDATE_ARG(globalConfig().maca_host_transport,
                        "MACA PG requires MC_MACA_HOST_TRANSPORT=1|true");
#endif
        // P2PHANDSHAKE publishes host_ip:<rpc_port> as the segment name. The
        // default host_ip is 127.0.0.1, which hangs multi-node jobs that forget
        // set_host_ip(); resolve a routable address when MASTER_ADDR indicates
        // multi-node (#4981).
        PG_TRY(ApplyResolvedHostIp(host_ip));
        PG_TRY_TE(engine->init(P2PHANDSHAKE, host_ip));
        engine_initialized = true;
    }
    if (!link_manager.isInitialized()) {
        PG_TRY(link_manager.init(rank, world_size, engine));
    }
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    int device_index = -1;
    const auto get_device_result = cudaGetDevice(&device_index);
    // The process-wide Context is shared by CPU and GPU communicators. A
    // CPU-only process may have no usable CUDA device, so device resources are
    // initialized only when CUDA is available. GPU communicator creation
    // checks that these resources exist.
    if (get_device_result == cudaSuccess) {
        PG_TRY(auto strong_stream, StrongStream::create(device_index));
        auto transfer_service = std::make_unique<DeviceTransferService>();
        PG_TRY(transfer_service->initialize(
            static_cast<GlobalRank>(rank), static_cast<uint32_t>(world_size),
            device_index, *engine, link_manager, kDefaultPeerAccessibleCapacity,
            kDefaultLocalStagingCapacity, *strong_stream, route_config));

        PG_TRY(auto workspace,
               DeviceCollectiveWorkspace::create(
                   *transfer_service, static_cast<GlobalRank>(rank),
                   static_cast<uint32_t>(world_size),
                   kDefaultDeviceCollectiveBufferSize));

        auto recovery_worker =
            std::make_unique<DeviceCollectiveRecoveryWorker>();
        PG_TRY(recovery_worker->start());

        device_collective_strong_stream = std::move(strong_stream);
        device_transfer_service = std::move(transfer_service);
        device_collective_workspace = std::move(workspace);
        device_collective_recovery_worker = std::move(recovery_worker);
    }
#endif

    global_rank = rank;
    max_world_size = world_size;
    initialized_ = true;
    return {};
}

PGResult<std::string> MooncakePGContext::launchCoordinator() {
    std::lock_guard<std::mutex> lock(state_mutex_);
    PG_TRY(checkRunning());
    PG_VALIDATE_STATE(
        initialized_,
        "Mooncake PG context must be initialized before launching the "
        "coordinator");
    PG_VALIDATE_STATE(global_rank == 0,
                      "only global rank 0 may start the coordinator");
    if (!coordinator_host) {
        // The coordinator publishes one algorithm policy for every rank.
        PG_TRY(auto all_reduce_algorithm,
               loadCollectiveAlgorithmFromEnvironment());
        auto candidate = std::make_unique<CoordinatorHost>(
            host_ip, max_world_size, fault_reconciliation_window_us,
            all_reduce_algorithm);
        PG_TRY(candidate->start());
        coordinator_host = std::move(candidate);
    }
    const auto& address = coordinator_host->getListenAddr();
    if (address.empty()) {
        return makePGError(PGErrorCode::SystemError,
                           "coordinator returned an empty address");
    }
    return address;
}

PGResult<void> MooncakePGContext::connectCoordinator(
    const std::string& coordinator_address) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    PG_TRY(checkRunning());
    PG_VALIDATE_STATE(
        initialized_,
        "Mooncake PG context must be initialized before connecting to the "
        "coordinator");
    PG_VALIDATE_ARG(!coordinator_address.empty(),
                    "coordinator address must not be empty");
    if (!agent_host) {
        DeviceTransferService* transfer_service = nullptr;
        DeviceCollectiveWorkspace* collective_workspace = nullptr;
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
        transfer_service = device_transfer_service.get();
        collective_workspace = device_collective_workspace.get();
#endif
        auto candidate = std::make_unique<AgentHost>(
            coordinator_address, host_ip, global_rank, max_world_size,
            transfer_service, collective_workspace, link_manager,
            fault_reconciliation_window_us);
        PG_TRY(candidate->start());
        agent_host = std::move(candidate);
    }
    return {};
}

PGResult<void> MooncakePGContext::setHostIp(std::string value) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    PG_TRY(checkRunning());
    PG_VALIDATE_ARG(!value.empty(), "host IP must not be empty");
    PG_VALIDATE_STATE(!initialized_ || host_ip == value,
                      "host IP cannot be changed after context initialization");
    if (!initialized_) host_ip = std::move(value);
    return {};
}

PGResult<void> MooncakePGContext::setExternalEngine(
    TransferEngine* transfer_engine) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    PG_TRY(checkRunning());
    auto* requested_engine =
        transfer_engine ? transfer_engine : owned_engine.get();
    PG_VALIDATE_STATE(
        !initialized_ || engine == requested_engine,
        "transfer engine cannot be changed after context initialization");
    if (!initialized_) {
        engine = requested_engine;
        engine_initialized = transfer_engine != nullptr;
        if (transfer_engine) {
            const auto endpoint = engine->getLocalIpAndPort();
            const auto derived_host = getHostNameWithoutPort(endpoint);
            PG_VALIDATE_STATE(
                !derived_host.empty(),
                "set_transfer_engine requires an initialized TransferEngine "
                "with a local endpoint");
            host_ip = derived_host;
        }
    }
    return {};
}

PGResult<void> MooncakePGContext::setDeviceFilter(
    std::vector<std::string> filters) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    PG_TRY(checkRunning());
    std::sort(filters.begin(), filters.end());
    filters.erase(std::unique(filters.begin(), filters.end()), filters.end());
    PG_VALIDATE_STATE(
        !initialized_ || device_filters_ == filters,
        "device filters cannot be changed after context initialization");
    if (!initialized_) {
        device_filters_ = filters;
        engine->setWhitelistFilters(std::move(filters));
    }
    return {};
}

PGResult<void> MooncakePGContext::setCollectiveTimeout(size_t timeout_us) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    PG_TRY(checkRunning());
    collective_timeout_us = timeout_us;
    return {};
}

PGResult<void> MooncakePGContext::setP2PTimeout(int64_t timeout_us) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    PG_TRY(checkRunning());
    PG_VALIDATE_ARG(timeout_us >= 0, "P2P timeout must not be negative");
    p2p_timeout_us = timeout_us;
    return {};
}

PGResult<void> MooncakePGContext::setFaultReconciliationWindow(
    int64_t timeout_us) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    PG_TRY(checkRunning());
    PG_VALIDATE_ARG(timeout_us >= 0,
                    "fault reconciliation window must not be negative");
    fault_reconciliation_window_us = timeout_us;
    if (agent_host) {
        agent_host->setFaultReconciliationWindow(timeout_us);
    }
    if (coordinator_host) {
        PG_TRY(coordinator_host->setFaultReconciliationWindow(timeout_us));
    }
    return {};
}

PGResult<void> MooncakePGContext::incrementCommUseCount() {
    std::lock_guard<std::mutex> lock(state_mutex_);
    PG_TRY(checkRunning());
    PG_VALIDATE_STATE(
        initialized_,
        "Mooncake PG context must be initialized before creating a "
        "communicator");
    PG_VALIDATE_STATE(
        agent_host,
        "Mooncake PG context must connect to a coordinator before creating "
        "a communicator");
    ++comm_use_count_;
    return {};
}

void MooncakePGContext::decrementCommUseCount() noexcept {
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (comm_use_count_ == 0) {
        LOG(ERROR) << "Mooncake PG communicator use count underflow";
        return;
    }
    --comm_use_count_;
}

PGResult<void> MooncakePGContext::shutdown() {
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (!shutdown_requested_) {
            if (comm_use_count_ != 0) {
                return makePGError(
                    PGErrorCode::ResourceBusy,
                    "Mooncake PG context still has active communicators");
            }
            shutdown_requested_ = true;
        }
    }

    if (agent_host) agent_host->shutdown();
    agent_host.reset();
    if (coordinator_host) coordinator_host->shutdown();
    coordinator_host.reset();

#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    if (device_collective_recovery_worker) {
        device_collective_recovery_worker->shutdown();
        device_collective_recovery_worker.reset();
    }
    device_collective_workspace.reset();
    if (device_transfer_service) {
        PG_TRY(device_transfer_service->shutdown());
        device_transfer_service.reset();
    }
    device_collective_strong_stream.reset();
#endif
    link_manager.shutdown();
    engine = nullptr;

    return {};
}

/**
 * @brief Initialize Mooncake communicator state
 */
PGResult<std::unique_ptr<MooncakeCommunicator>> MooncakeCommunicator::create(
    MooncakePGContext& context, MooncakeCommunicatorConfig config) {
    PG_VALIDATE_STATE(context.engine,
                      "Mooncake PG context has no transfer engine");
    PG_VALIDATE_STATE(
        context.agent_host,
        "Mooncake PG context must connect to a coordinator before creating "
        "a communicator");

    auto communicator = std::unique_ptr<MooncakeCommunicator>(
        new MooncakeCommunicator(context, config));
    PG_TRY(communicator->initialize(std::move(config)));
    return communicator;
}

MooncakeCommunicator::MooncakeCommunicator(
    MooncakePGContext& context, const MooncakeCommunicatorConfig& config)
    : context_(context),
      agent_(*context_.agent_host),
      rank_(config.rank),
      initial_size_(config.size),
      max_group_size_(config.max_group_size > 0 ? config.max_group_size
                                                : config.size),
      device_index_(config.device_index),
      is_cpu_(config.is_cpu),
      preferred_gpu_collective_backend_(
          config.preferred_gpu_collective_backend),
      active_ranks_mirror_(config.active_ranks_mirror),
      active_ranks_mirror_is_device_(config.active_ranks_mirror_is_device),
      active_ranks_mirror_device_index_(
          config.active_ranks_mirror_device_index) {}

PGResult<void> MooncakeCommunicator::initialize(
    MooncakeCommunicatorConfig config) {
    PG_VALIDATE_ARG(initial_size_ > 0 && initial_size_ <= max_group_size_,
                    "group size exceeds max_group_size");
    PG_VALIDATE_ARG(max_group_size_ > 0 && max_group_size_ <= kMaxNumRanks,
                    "max_group_size is outside the supported range");
    PG_VALIDATE_ARG(rank_ >= 0 && rank_ < initial_size_,
                    "rank is outside the initial group");
    PG_VALIDATE_ARG(!config.group_bootstrap_id.empty(),
                    "group bootstrap id must not be empty");
    PG_VALIDATE_ARG(
        !config.auto_sync_on_failure || config.auto_deactivate_on_failure,
        "auto_sync_on_failure requires auto_deactivate_on_failure");
    PG_VALIDATE_ARG(
        !active_ranks_mirror_ || config.active_ranks_mirror_count >=
                                     static_cast<size_t>(max_group_size_),
        "active-ranks mirror is too small");
    PG_VALIDATE_ARG(!active_ranks_mirror_ || !active_ranks_mirror_is_device_ ||
                        active_ranks_mirror_device_index_ >= 0,
                    "device active-ranks mirror requires a valid device index");

    PG_VALIDATE_ARG(
        config.global_ranks.size() == static_cast<size_t>(initial_size_),
        "global rank count must equal communicator size");
    std::array<bool, kMaxNumRanks> seen_global_ranks{};
    for (const auto global_rank : config.global_ranks) {
        PG_VALIDATE_ARG(
            global_rank >= 0 && global_rank < context_.max_world_size,
            "global rank is outside the process world");
        PG_VALIDATE_ARG(!seen_global_ranks[global_rank],
                        "global ranks contains duplicates");
        seen_global_ranks[global_rank] = true;
    }
    PG_VALIDATE_ARG(config.global_ranks[rank_] == context_.global_rank,
                    "communicator rank does not map to the process global "
                    "rank");
    auto initial_rank_order = std::move(config.global_ranks);

    bool local_sync_enabled = false;
    PG_TRY(applyLocalSyncEnvironment(local_sync_enabled));

#if defined(USE_CUDA)
    // Same-host peers store collective chunks straight into the receive
    // buffers through peer copies, by default only those reached over NVLink.
    // The device backend's P2P route has a switch of its own.
    bool peer_copy_enabled = true;
    bool peer_copy_nvlink_only = true;
    PG_TRY(
        applyNvlinkCopyEnvironment(peer_copy_enabled, peer_copy_nvlink_only));
#endif

    // Memory location for device-specific buffers. Always kWildcardLocation for
    // a CPU communicator, and for an XPU one (see below).
    std::optional<GpuDeviceGuard> device_guard;
    std::string location = kWildcardLocation;
    if (!is_cpu_) {
#ifdef USE_XPU
        // Only TENT has an Intel XPU transport.
        PG_VALIDATE_STATE(context_.engine->isUsingTent(),
                          "Mooncake PG on Intel XPU moves device memory "
                          "through TENT; set MC_USE_TENT=1");
        // Each held task of the XPU worker keeps a SYCL host-task thread busy.
        const char* host_task_threads = std::getenv(kPgXpuHostTaskPoolEnv);
        PG_VALIDATE_STATE(
            host_task_threads &&
                std::atoi(host_task_threads) >= kPgXpuMinHostTaskThreads,
            std::string("Mooncake PG on Intel XPU needs ") +
                kPgXpuHostTaskPoolEnv +
                " >= " + std::to_string(kPgXpuMinHostTaskThreads) +
                ", set before the process runs its first SYCL host task; it "
                "is " +
                (host_task_threads ? host_task_threads : "unset"));
#endif
        if (device_index_ < 0) {
            PG_TRY_CUDA(cudaGetDevice(&device_index_));
        }
        PG_TRY(device_guard, GpuDeviceGuard::create(device_index_));
#ifndef USE_XPU
        location = GPU_PREFIX + std::to_string(device_index_);
#else
        // TENT finds the device of XPU memory from its pointer, in TENT's
        // numbering of every Level Zero GPU. device_index_ is PyTorch's number,
        // which leaves out integrated GPUs when a discrete one is present, and
        // an "xpu:N" from PG would replace the device TENT found.
#endif
    }
    if (active_ranks_mirror_ && active_ranks_mirror_is_device_) {
        PG_TRY(active_ranks_mirror_stream_,
               GpuStream::createNonBlocking(active_ranks_mirror_device_index_));
        PG_TRY_CUDA(cudaHostAlloc(
            reinterpret_cast<void**>(&active_ranks_mirror_staging_),
            max_group_size_ * sizeof(*active_ranks_mirror_staging_),
            cudaHostAllocPortable));
    }
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    if (!is_cpu_) {
        PG_VALIDATE_STATE(context_.device_transfer_service,
                          "device transfer service is unavailable");
        PG_VALIDATE_STATE(context_.device_collective_workspace &&
                              context_.device_collective_strong_stream,
                          "device collective device resources are unavailable");
        int32_t* control_update_active_ranks_mirror = nullptr;
        if (active_ranks_mirror_ && active_ranks_mirror_is_device_ &&
            active_ranks_mirror_device_index_ == device_index_) {
            control_update_active_ranks_mirror = active_ranks_mirror_;
        }
        PG_TRY(device_collective_,
               DeviceCollectiveRuntime::create(
                   *context_.device_transfer_service,
                   *context_.device_collective_workspace,
                   *context_.device_collective_strong_stream, device_index_,
                   rank_, max_group_size_, control_update_active_ranks_mirror,
                   context_.collective_timeout_us));
    }
#endif

    // Register collective buffers.
    for (size_t index = 0; index < 2; ++index) {
        if (is_cpu_) {
            send_buffer_[index] = std::malloc(kBufferSize);
            recv_buffer_[index] = std::malloc(kBufferSize);
            PG_ASSERT(send_buffer_[index] && recv_buffer_[index],
                      "failed to allocate CPU collective buffers");
        } else {
            PG_TRY_CUDA(cudaMalloc(&send_buffer_[index], kBufferSize));
            PG_TRY_CUDA(cudaMalloc(&recv_buffer_[index], kBufferSize));
        }
        PG_TRY_TE(context_.engine->registerLocalMemory(send_buffer_[index],
                                                       kBufferSize, location));
        PG_TRY_TE(context_.engine->registerLocalMemory(recv_buffer_[index],
                                                       kBufferSize, location));

        // Register CPU synchronization regions (see HalfSendSync and
        // HalfRecvSync). A half receives into two sets of flags, used by its
        // consecutive runs in turn: a rank clears a run's flags when it
        // finishes that run, and a faster peer may already have written its
        // flag for the next run. A GPU communicator's send region is mapped
        // into the device, which counts this rank's reads there.
        if (is_cpu_) {
            cpu_sync_send_region_[index] =
                new int32_t[sizeof(HalfSendSync) / sizeof(int32_t)]{};
        } else {
            PG_TRY_CUDA(cudaHostAlloc(
                reinterpret_cast<void**>(&cpu_sync_send_region_[index]),
                sizeof(HalfSendSync), cudaHostAllocMapped));
            std::memset(cpu_sync_send_region_[index], 0, sizeof(HalfSendSync));
        }
        cpu_sync_recv_region_[index] =
            new int32_t[sizeof(HalfRecvSync) / sizeof(int32_t)]{};
        PG_TRY_TE(context_.engine->registerLocalMemory(
            cpu_sync_send_region_[index], sizeof(HalfSendSync),
            kWildcardLocation));
        PG_TRY_TE(context_.engine->registerLocalMemory(
            cpu_sync_recv_region_[index], sizeof(HalfRecvSync),
            kWildcardLocation));
    }

#if defined(USE_CUDA)
    if (!is_cpu_ && peer_copy_enabled) {
        peer_mappings_.initialize(device_index_, rank_, recv_buffer_[0],
                                  recv_buffer_[1], kBufferSize,
                                  peer_copy_nvlink_only);
    }
#endif

    if (is_cpu_) {
        p2p_device_worker_ =
            context_.p2p_device_worker_manager.getCPUWorker(context_.engine);
        worker_ = context_.worker_manager.GetCPUWorker();
    } else {
        p2p_device_worker_ = context_.p2p_device_worker_manager.getCUDAWorker(
            device_index_, location, context_.engine);
        worker_ = context_.worker_manager.GetCUDAWorker(device_index_);
        preloadReduceKernels();
    }
    worker_->Start();

    p2p_proxy_ = std::make_shared<P2PProxy>(
        context_.engine,
        P2PProxy::Options{.is_cpu = is_cpu_,
                          .rank = rank_,
                          .size = max_group_size_,
                          .cuda_device_index = device_index_,
                          .p2p_timeout_us = &context_.p2p_timeout_us});
    p2p_device_worker_->registerProxy(p2p_proxy_);

    meta_ = std::make_shared<TransferGroupMeta>();
    for (int index = 0; index < kMaxNumRanks; ++index) {
        meta_->segmentIDs[index] = static_cast<TransferMetadata::SegmentID>(-1);
        meta_->rankEpochs[index] = 0;
        meta_->rankStates[index] = RankState::Offline;
        meta_->rank_order[index] = kInvalidGlobalRank;
    }
    meta_->rank = rank_;
    meta_->globalRank = initial_rank_order[rank_];
    for (int index = 0; index < initial_size_; ++index) {
        meta_->rank_order[index] = initial_rank_order[index];
    }
    meta_->maxGroupSize = max_group_size_;  // slot capacity
    meta_->activeSize.store(initial_size_, std::memory_order_relaxed);
    meta_->taskCount = 0;
    meta_->collectiveTimeoutUs = &context_.collective_timeout_us;
    meta_->engine = context_.engine;
    meta_->communicator = this;
    meta_->autoSyncOnFailure = config.auto_sync_on_failure;
    if (active_ranks_mirror_ && active_ranks_mirror_is_device_ &&
        active_ranks_mirror_device_index_ == device_index_) {
        meta_->activeRanksMirrorDevice = active_ranks_mirror_;
    }
    if (peer_mappings_.enabled()) {
        meta_->peerMappings = &peer_mappings_;
        meta_->peerReplacedAt = peer_mappings_.replacedAtHostPointer();
    }
    if (local_sync_enabled) {
        meta_->localSyncAllowsTeData =
            context_.engine && context_.engine->isTcpOnly();
        local_sync_ = std::make_unique<CollectiveLocalSync>();
        local_sync_->initialize(rank_);
        if (local_sync_->hasLocalInbox()) meta_->localSync = local_sync_.get();
    }
    p2p_proxy_->bindMeta(meta_);

    // Active ranks will be filled by applyGroupState, so only allocate their
    // storage here.
    meta_->maybeActivatable = new bool[max_group_size_]{};
    if (is_cpu_) {
        meta_->activeRanks = new bool[max_group_size_]{};
        meta_->activeRanksDevice = meta_->activeRanks;
    } else {
        PG_TRY_CUDA(cudaHostAlloc(&meta_->activeRanks,
                                  max_group_size_ * sizeof(bool),
                                  cudaHostAllocMapped));
        PG_TRY_CUDA(cudaHostGetDevicePointer(&meta_->activeRanksDevice,
                                             meta_->activeRanks, 0));
        std::fill_n(meta_->activeRanks, max_group_size_, false);
    }
    meta_->halfReads = reinterpret_cast<HalfSendSync*>(cpu_sync_send_region_[0])
                           ->readCounts.halfReads;
    if (is_cpu_) {
        meta_->halfReadsDevice = meta_->halfReads;
    } else {
        PG_TRY_CUDA(cudaHostGetDevicePointer(&meta_->halfReadsDevice,
                                             meta_->halfReads, 0));
    }

    // Initial local endpoint info.
    DeviceGroupEndpoint device_group_endpoint;
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    if (device_collective_) {
        device_group_endpoint = device_collective_->localEndpoint();
    }
#endif
    meta_->segmentInfos[rank_] = GroupEndpointInfo{
        .send_buffer = {reinterpret_cast<uint64_t>(send_buffer_[0]),
                        reinterpret_cast<uint64_t>(send_buffer_[1])},
        .recv_buffer = {reinterpret_cast<uint64_t>(recv_buffer_[0]),
                        reinterpret_cast<uint64_t>(recv_buffer_[1])},
        .send_sync = {reinterpret_cast<uint64_t>(cpu_sync_send_region_[0]),
                      reinterpret_cast<uint64_t>(cpu_sync_send_region_[1])},
        .recv_sync = {reinterpret_cast<uint64_t>(cpu_sync_recv_region_[0]),
                      reinterpret_cast<uint64_t>(cpu_sync_recv_region_[1])},
        .p2p_credit_region =
            reinterpret_cast<uint64_t>(p2p_proxy_->credit_region()),
        .p2p_ack_region = reinterpret_cast<uint64_t>(p2p_proxy_->ack_region()),
        .device_collective = std::move(device_group_endpoint),
        .collective_peer = peer_mappings_.localEndpoint(),
        .collective_local_sync =
            local_sync_ ? local_sync_->localEndpoint() : std::nullopt,
    };

#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    if (device_collective_) {
        PG_VALIDATE_STATE(context_.device_collective_recovery_worker,
                          "device collective recovery worker is unavailable");
        PG_TRY(device_collective_->enableRecovery(
            *context_.device_collective_recovery_worker,
            [this](InGroupRank failed_rank) -> PGResult<void> {
                PG_VALIDATE_STATE(meta_,
                                  "device collective group metadata is "
                                  "unavailable during recovery");
                const auto failed_global_rank = meta_->rank_order[failed_rank];
                PG_VALIDATE_STATE(
                    failed_global_rank >= 0 &&
                        failed_global_rank < context_.max_world_size,
                    "device collective failure has no global-rank mapping");

                LinkEvent event;
                event.events.assign(context_.max_world_size,
                                    LinkEvent::EventType::None);
                event.target_rank_epochs.assign(context_.max_world_size, 0);
                event.events[failed_global_rank] =
                    LinkEvent::EventType::Failure;
                event.target_rank_epochs[failed_global_rank] =
                    meta_->rankEpochs[failed_global_rank];
                agent_.pushLinkEvent(event);

                if (meta_->autoSyncOnFailure) {
                    PG_TRY(auto response, syncAfterFailure());
                    PG_ASSERT(
                        response.status != SyncAfterFailureStatus::Rejected,
                        "device collective recovery was rejected: " +
                            response.reject_reason);
                }
                return {};
            }));
    }
#endif

    // Control Plane Initialization

    // Wait for Agent registration.
    PG_TRY(agent_.waitUntilRegistered(std::chrono::seconds(30)));

    // The PyTorch-provided group id is only a bootstrap id. The Coordinator
    // resolves it together with rank order into a process-lifetime GroupId. CPU
    // and device communicators use independent namespaces.
    auto bootstrap_id = std::string(is_cpu_ ? "cpu:" : "device:") +
                        std::move(config.group_bootstrap_id);

    // Register this group with the Agent, publish the local endpoint, and block
    // until the Coordinator says it is ready. Group registration is
    // synchronous.
    auto group_result = agent_.registerGroup(
        std::move(bootstrap_id), max_group_size_, std::move(initial_rank_order),
        preferred_gpu_collective_backend_, config.group_resolve_policy,
        config.auto_deactivate_on_failure, this);
    if (!group_result.has_value()) {
        return makePGError(std::move(group_result).error());
    }
    meta_->group_id = std::move(group_result.value());

    if (!isValidGroup()) {
        // Registration rejection is scoped to this communicator. Keep the Agent
        // and every other group untouched, and use the pre-join local-only
        // collective behavior with an effective {self} membership.
        std::fill_n(meta_->activeRanks, max_group_size_, false);
        meta_->activeRanks[rank_] = true;
        meta_->autoSyncOnFailure = false;
        PG_TRY(syncActiveRanksMirror());
        refreshSegmentID(rank_);
        LOG(WARNING) << "Mooncake communicator rank=" << meta_->globalRank
                     << " is using local-only execution because group "
                        "registration was rejected";
        return {};
    }

    PG_TRY(agent_.publishLocalEndpoint(buildEndpointMetadata()));
    PG_TRY(
        agent_.waitUntilGroupReady(meta_->group_id, std::chrono::seconds(300)));

    // Initialize all peer segment IDs from the LinkManager. Subsequent updates
    // (endpoint changes, disconnects) are handled by NotifyLinkRefreshed.
    for (int local = 0; local < max_group_size_; ++local) {
        refreshSegmentID(local);
    }
    // Map the founding peers now, so that a collective first issued under a
    // stream capture can still use peer copies.
    peer_mappings_.refresh();
    return {};
}

MooncakeCommunicator::~MooncakeCommunicator() {
    try {
        auto result = shutdown();
        if (!result.has_value()) {
            LOG(ERROR) << "Mooncake communicator shutdown failed: "
                       << result.error().message;
        }
    } catch (const std::exception& error) {
        LOG(ERROR) << "Mooncake communicator shutdown failed: " << error.what();
    }
    // Shutdown could fail before the drain or time out during it. A worker
    // still holding the table can poll and publish through its mappings.
    if (meta_ && meta_->localSync) (void)local_sync_.release();
}

int MooncakeCommunicator::getSize() const {
    if (!meta_ || meta_->extensionMode.load(std::memory_order_acquire) !=
                      CollectiveExtensionState::Normal) {
        return initial_size_;
    }
    return meta_->activeSize.load(std::memory_order_acquire);
}

PGResult<void> MooncakeCommunicator::checkOpState(OpType op) const {
    PG_VALIDATE_STATE(!shutdown_requested_, "communicator is shutting down");
    PG_ASSERT(meta_, "initialized communicator has no group metadata");
    const auto mode = meta_->extensionMode.load(std::memory_order_acquire);
    if (isValidGroup()) {
        PG_VALIDATE_STATE(
            meta_->rankStates[meta_->globalRank] != RankState::Offline,
            "rank " + std::to_string(meta_->globalRank) +
                " is offline and cannot perform operations");
    }
    PG_VALIDATE_STATE(mode != CollectiveExtensionState::Quiescing,
                      "rank is quiescing and cannot issue operations");

    const bool is_p2p = op == OpType::Send || op == OpType::Recv;
    if (is_p2p) {
        // P2P operations require an valid group
        PG_VALIDATE_STATE(isValidGroup(),
                          "P2P is unavailable for an invalid group");
    } else {
        // Collectives in an invalid group remain local-only
        PG_VALIDATE_STATE(mode == CollectiveExtensionState::Isolated ||
                              meta_->activeRanks[rank_],
                          "rank is not active in this group");
    }
    return {};
}

PGResult<void> MooncakeCommunicator::initializeFailedRanksHint(
    int32_t* failed_ranks_hint, size_t failed_ranks_hint_count) const {
    PG_VALIDATE_ARG(failed_ranks_hint, "failed-ranks hint is null");
    PG_VALIDATE_ARG(
        failed_ranks_hint_count >= static_cast<size_t>(max_group_size_),
        "failed-ranks hint buffer is too small");
    std::fill_n(failed_ranks_hint, max_group_size_, int32_t{0});
    return {};
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::sendCpu(
    const void* buffer, size_t count, DataType datatype, int peer,
    int32_t* failed_ranks_hint, size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(is_cpu_, "sendCpu requires a CPU communicator");
    return enqueueSend(buffer, count, datatype, peer, nullptr,
                       failed_ranks_hint, failed_ranks_hint_count);
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::sendGpu(
    const void* buffer, size_t count, DataType datatype, int peer,
    cudaStream_t stream, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(!is_cpu_, "sendGpu requires a GPU communicator");
    return enqueueSend(buffer, count, datatype, peer, stream, failed_ranks_hint,
                       failed_ranks_hint_count);
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::enqueueSend(
    const void* buffer, size_t count, DataType datatype, int peer,
    cudaStream_t stream, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_TRY(checkOpState(OpType::Send));
    PG_TRY(auto bytes, getByteCount(count, datatype));
    PG_VALIDATE_ARG(buffer || bytes == 0, "send buffer is null");
    PG_TRY(checkP2PPeer(*meta_, peer, max_group_size_, "P2P send"));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    auto completion = std::make_shared<std::promise<void>>();
    auto future = completion->get_future().share();
    auto result = std::make_unique<WorkCompletion>(std::move(future));
    p2p_proxy_->enqueueSend(P2PProxy::SendOp{
        .buffer_ = buffer,
        .size_ = bytes,
        .peer_rank_ = peer,
        .cuda_stream_ = stream,
        .completion_ = completion,
        .failed_ranks_hint_ = failed_ranks_hint,
    });
    return result;
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::recvCpu(
    void* buffer, size_t count, DataType datatype, int peer,
    int32_t* failed_ranks_hint, size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(is_cpu_, "recvCpu requires a CPU communicator");
    return enqueueRecv(buffer, count, datatype, peer, nullptr,
                       failed_ranks_hint, failed_ranks_hint_count);
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::recvGpu(
    void* buffer, size_t count, DataType datatype, int peer,
    cudaStream_t stream, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(!is_cpu_, "recvGpu requires a GPU communicator");
    return enqueueRecv(buffer, count, datatype, peer, stream, failed_ranks_hint,
                       failed_ranks_hint_count);
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::enqueueRecv(
    void* buffer, size_t count, DataType datatype, int peer,
    cudaStream_t stream, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_TRY(checkOpState(OpType::Recv));
    PG_TRY(auto bytes, getByteCount(count, datatype));
    PG_VALIDATE_ARG(buffer || bytes == 0, "recv buffer is null");
    PG_TRY(checkP2PPeer(*meta_, peer, max_group_size_, "P2P recv"));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    auto completion = std::make_shared<std::promise<void>>();
    auto future = completion->get_future().share();
    auto result = std::make_unique<WorkCompletion>(std::move(future));
    p2p_proxy_->enqueueRecv(P2PProxy::RecvOp{
        .buffer_ = buffer,
        .size_ = bytes,
        .peer_rank_ = peer,
        .cuda_stream_ = stream,
        .completion_ = completion,
        .failed_ranks_hint_ = failed_ranks_hint,
    });
    return result;
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::broadcastCpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    int root, int32_t* failed_ranks_hint, size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(is_cpu_, "broadcastCpu requires a CPU communicator");
    PG_TRY(checkOpState(OpType::Broadcast));
    PG_TRY(auto bytes, getByteCount(count, datatype));
    PG_TRY(checkRoot(root, max_group_size_, "broadcast"));
    const bool is_root = root == rank_;
    if (is_root) {
        PG_TRY(checkBuffer(send_buffer, bytes, "send buffer"));
    }
    PG_TRY(checkBuffer(recv_buffer, bytes, "receive buffer"));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    return worker_->putTaskCpu(
        OpType::Broadcast, bytes, root, meta_, failed_ranks_hint,
        [=](void* dst, size_t pos, size_t size) {
            if (is_root) {
                std::memcpy(dst, static_cast<const char*>(send_buffer) + pos,
                            size);
            }
        },
        [=](void* src, size_t pos, size_t size) {
            std::memcpy(static_cast<char*>(recv_buffer) + pos, src, size);
        });
}

PGResult<void> MooncakeCommunicator::broadcastGpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    int root, cudaStream_t stream, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(!is_cpu_, "broadcastGpu requires a GPU communicator");
    PG_TRY(checkOpState(OpType::Broadcast));
    PG_TRY(auto bytes, getByteCount(count, datatype));
    PG_TRY(checkRoot(root, max_group_size_, "broadcast"));
    const bool is_root = root == rank_;
    if (is_root) {
        PG_TRY(checkBuffer(send_buffer, bytes, "send buffer"));
    }
    PG_TRY(checkBuffer(recv_buffer, bytes, "receive buffer"));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    worker_->putTaskCuda(
        OpType::Broadcast, bytes, root, meta_, stream, failed_ranks_hint,
        [=](void* dst, size_t pos, size_t size, cudaStream_t enqueue_stream) {
            if (is_root) {
                copyDeviceToDevice(dst,
                                   static_cast<const char*>(send_buffer) + pos,
                                   size, enqueue_stream);
            }
        },
        [=](void* src, size_t pos, size_t size, cudaStream_t enqueue_stream) {
            copyDeviceToDevice(static_cast<char*>(recv_buffer) + pos, src, size,
                               enqueue_stream);
        });
    return {};
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::allReduceCpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    ReduceOp op, int32_t* failed_ranks_hint, size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(is_cpu_, "allReduceCpu requires a CPU communicator");
    PG_TRY(checkOpState(OpType::AllReduce));
    PG_TRY(auto bytes, getByteCount(count, datatype));
    PG_TRY(checkBuffer(send_buffer, bytes, "send buffer"));
    PG_TRY(checkBuffer(recv_buffer, bytes, "receive buffer"));
    PG_TRY(checkReduction(datatype, op, true));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    return worker_->putTaskCpu(
        OpType::AllReduce, bytes, 0, meta_, failed_ranks_hint,
        [=](void* dst, size_t pos, size_t size) {
            std::memcpy(dst, static_cast<const char*>(send_buffer) + pos, size);
        },
        [=, this](void* src, size_t pos, size_t size) {
            std::memset(static_cast<char*>(recv_buffer) + pos, 0, size);
            launchReduceCpu(recv_buffer, datatype, pos, size, src, active_size,
                            op, meta_->activeRanks);
        });
}

PGResult<void> MooncakeCommunicator::allReduceGpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    ReduceOp op, cudaStream_t stream, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(!is_cpu_, "allReduceGpu requires a GPU communicator");
    PG_TRY(checkOpState(OpType::AllReduce));
    PG_TRY(auto bytes, getByteCount(count, datatype));
    PG_TRY(checkBuffer(send_buffer, bytes, "send buffer"));
    PG_TRY(checkBuffer(recv_buffer, bytes, "receive buffer"));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    if (gpu_collective_backend_ == GpuCollectiveBackend::New) {
        PG_ASSERT(device_collective_,
                  "new GPU collective backend is selected without a local "
                  "runtime");
        if (!isDeviceAllReduceCombinationSupported(datatype, op)) {
            return makePGError(
                PGErrorCode::NotSupported,
                "datatype/reduction combination is not supported by device "
                "AllReduce");
        }
        return device_collective_->enqueueAllReduce(send_buffer, recv_buffer,
                                                    count, datatype, op, stream,
                                                    failed_ranks_hint);
    }
#else
    PG_ASSERT(gpu_collective_backend_ != GpuCollectiveBackend::New,
              "new GPU collective backend is unavailable in this build");
#endif
    // Only the MooncakeWorker path reaches here; device collectives validate
    // their own datatype/op capability matrix.
    PG_TRY(checkReduction(datatype, op, false));
    const int active_size = getSize();
    worker_->putTaskCuda(
        OpType::AllReduce, bytes, 0, meta_, stream, failed_ranks_hint,
        [=](void* dst, size_t pos, size_t size, cudaStream_t enqueue_stream) {
            copyDeviceToDevice(dst, static_cast<const char*>(send_buffer) + pos,
                               size, enqueue_stream);
        },
        [=, this](void* src, size_t pos, size_t size,
                  cudaStream_t enqueue_stream) {
            PG_ASSERT_CUDA(
                cudaMemsetAsync(static_cast<char*>(recv_buffer) + pos, 0, size,
                                enqueue_stream));
            launchReduceKernel(recv_buffer, datatype, pos, size, src,
                               active_size, op, meta_->activeRanksDevice,
                               enqueue_stream);
        });
    return {};
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::allGatherCpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    int32_t* failed_ranks_hint, size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(is_cpu_, "allGatherCpu requires a CPU communicator");
    PG_TRY(checkOpState(OpType::AllGather));
    PG_TRY(auto send_bytes, getByteCount(count, datatype));
    PG_TRY(checkBuffer(send_buffer, send_bytes, "send buffer"));
    PG_TRY(checkBuffer(recv_buffer, send_bytes, "receive buffer"));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    return worker_->putTaskCpu(
        OpType::AllGather, send_bytes, 0, meta_, failed_ranks_hint,
        [=](void* dst, size_t pos, size_t size) {
            std::memcpy(dst, static_cast<const char*>(send_buffer) + pos, size);
        },
        [=, this](void* src, size_t pos, size_t size) {
            copyPeerSlicesCpu(static_cast<char*>(recv_buffer) + pos, send_bytes,
                              src, size, size, active_size, meta_->activeRanks);
        });
}

PGResult<void> MooncakeCommunicator::allGatherGpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    cudaStream_t stream, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(!is_cpu_, "allGatherGpu requires a GPU communicator");
    PG_TRY(checkOpState(OpType::AllGather));
    PG_TRY(auto send_bytes, getByteCount(count, datatype));
    PG_TRY(checkBuffer(send_buffer, send_bytes, "send buffer"));
    PG_TRY(checkBuffer(recv_buffer, send_bytes, "receive buffer"));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    char* direct_output = nullptr;
#if defined(USE_CUDA)
    // The input spans one slice and the output spans two. Compare distances
    // without forming end pointers or doubling send_bytes.
    if (initial_size_ == 2 && max_group_size_ == 2 && active_size == 2) {
        const auto src = reinterpret_cast<uintptr_t>(send_buffer);
        const auto dst = reinterpret_cast<uintptr_t>(recv_buffer);
        const bool disjoint =
            src < dst ? dst - src >= send_bytes : (src - dst) / 2 >= send_bytes;
        if (disjoint) direct_output = static_cast<char*>(recv_buffer);
    }
#endif
    worker_->putTaskCuda(
        OpType::AllGather, send_bytes, 0, meta_, stream, failed_ranks_hint,
        [=](void* dst, size_t pos, size_t size, cudaStream_t enqueue_stream) {
            copyDeviceToDevice(dst, static_cast<const char*>(send_buffer) + pos,
                               size, enqueue_stream);
        },
        [=, this](void* src, size_t pos, size_t size,
                  cudaStream_t enqueue_stream) {
            copyPeerSlicesDevice(static_cast<char*>(recv_buffer) + pos,
                                 send_bytes, src, size, size, active_size,
                                 meta_->activeRanks, enqueue_stream);
        },
        direct_output);
    return {};
}

PGResult<std::unique_ptr<WorkCompletion>>
MooncakeCommunicator::reduceScatterCpu(const void* send_buffer,
                                       void* recv_buffer, size_t count,
                                       DataType datatype, ReduceOp op,
                                       int32_t* failed_ranks_hint,
                                       size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(is_cpu_, "reduceScatterCpu requires a CPU communicator");
    PG_TRY(checkOpState(OpType::ReduceScatter));
    PG_TRY(auto recv_bytes, getByteCount(count, datatype));
    PG_TRY(checkBuffer(send_buffer, recv_bytes, "send buffer"));
    PG_TRY(checkBuffer(recv_buffer, recv_bytes, "receive buffer"));
    PG_TRY(checkReduction(datatype, op, true));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    return worker_->putTaskCpu(
        OpType::ReduceScatter, recv_bytes, 0, meta_, failed_ranks_hint,
        [=, this](void* dst, size_t pos, size_t size) {
            copyPeerSlicesCpu(
                dst, size, static_cast<const char*>(send_buffer) + pos,
                recv_bytes, size, active_size, meta_->activeRanks);
        },
        [=, this](void* src, size_t pos, size_t size) {
            std::memset(static_cast<char*>(recv_buffer) + pos, 0, size);
            launchReduceCpu(recv_buffer, datatype, pos, size, src, active_size,
                            op, meta_->activeRanks);
        });
}

PGResult<void> MooncakeCommunicator::reduceScatterGpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    ReduceOp op, cudaStream_t stream, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(!is_cpu_, "reduceScatterGpu requires a GPU communicator");
    PG_TRY(checkOpState(OpType::ReduceScatter));
    PG_TRY(auto recv_bytes, getByteCount(count, datatype));
    PG_TRY(checkBuffer(send_buffer, recv_bytes, "send buffer"));
    PG_TRY(checkBuffer(recv_buffer, recv_bytes, "receive buffer"));
    PG_TRY(checkReduction(datatype, op, false));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    worker_->putTaskCuda(
        OpType::ReduceScatter, recv_bytes, 0, meta_, stream, failed_ranks_hint,
        [=, this](void* dst, size_t pos, size_t size,
                  cudaStream_t enqueue_stream) {
            copyPeerSlicesDevice(dst, size,
                                 static_cast<const char*>(send_buffer) + pos,
                                 recv_bytes, size, active_size,
                                 meta_->activeRanks, enqueue_stream);
        },
        [=, this](void* src, size_t pos, size_t size,
                  cudaStream_t enqueue_stream) {
            PG_ASSERT_CUDA(
                cudaMemsetAsync(static_cast<char*>(recv_buffer) + pos, 0, size,
                                enqueue_stream));
            launchReduceKernel(recv_buffer, datatype, pos, size, src,
                               active_size, op, meta_->activeRanksDevice,
                               enqueue_stream);
        });
    return {};
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::allToAllCpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    int32_t* failed_ranks_hint, size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(is_cpu_, "allToAllCpu requires a CPU communicator");
    PG_TRY(checkOpState(OpType::AllToAll));
    PG_TRY(auto peer_bytes, getByteCount(count, datatype));
    PG_TRY(checkBuffer(send_buffer, peer_bytes, "send buffer"));
    PG_TRY(checkBuffer(recv_buffer, peer_bytes, "receive buffer"));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    return worker_->putTaskCpu(
        OpType::AllToAll, peer_bytes, 0, meta_, failed_ranks_hint,
        [=, this](void* dst, size_t pos, size_t size) {
            copyPeerSlicesCpu(
                dst, size, static_cast<const char*>(send_buffer) + pos,
                peer_bytes, size, active_size, meta_->activeRanks);
        },
        [=, this](void* src, size_t pos, size_t size) {
            copyPeerSlicesCpu(static_cast<char*>(recv_buffer) + pos, peer_bytes,
                              src, size, size, active_size, meta_->activeRanks);
        });
}

PGResult<void> MooncakeCommunicator::allToAllGpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    cudaStream_t stream, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(!is_cpu_, "allToAllGpu requires a GPU communicator");
    PG_TRY(checkOpState(OpType::AllToAll));
    PG_TRY(auto peer_bytes, getByteCount(count, datatype));
    PG_TRY(checkBuffer(send_buffer, peer_bytes, "send buffer"));
    PG_TRY(checkBuffer(recv_buffer, peer_bytes, "receive buffer"));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    worker_->putTaskCuda(
        OpType::AllToAll, peer_bytes, 0, meta_, stream, failed_ranks_hint,
        [=, this](void* dst, size_t pos, size_t size,
                  cudaStream_t enqueue_stream) {
            copyPeerSlicesDevice(dst, size,
                                 static_cast<const char*>(send_buffer) + pos,
                                 peer_bytes, size, active_size,
                                 meta_->activeRanks, enqueue_stream);
        },
        [=, this](void* src, size_t pos, size_t size,
                  cudaStream_t enqueue_stream) {
            copyPeerSlicesDevice(static_cast<char*>(recv_buffer) + pos,
                                 peer_bytes, src, size, size, active_size,
                                 meta_->activeRanks, enqueue_stream);
        });
    return {};
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::barrierCpu(
    int32_t* failed_ranks_hint, size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(is_cpu_, "barrierCpu requires a CPU communicator");
    PG_TRY(checkOpState(OpType::Barrier));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    return worker_->putTaskCpu(
        OpType::Barrier, kBarrierDummySize, 0, meta_, failed_ranks_hint,
        [](void*, size_t, size_t) {}, [](void*, size_t, size_t) {});
}

PGResult<void> MooncakeCommunicator::barrierGpu(
    cudaStream_t stream, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(!is_cpu_, "barrierGpu requires a GPU communicator");
    PG_TRY(checkOpState(OpType::Barrier));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    worker_->putTaskCuda(
        OpType::Barrier, kBarrierDummySize, 0, meta_, stream, failed_ranks_hint,
        [](void*, size_t, size_t, cudaStream_t) {},
        [](void*, size_t, size_t, cudaStream_t) {});
    return {};
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::reduceCpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    ReduceOp op, int root, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(is_cpu_, "reduceCpu requires a CPU communicator");
    PG_TRY(checkOpState(OpType::Reduce));
    PG_TRY(auto bytes, getByteCount(count, datatype));
    PG_TRY(checkRoot(root, max_group_size_, "reduce"));
    PG_TRY(checkBuffer(send_buffer, bytes, "send buffer"));
    const bool is_root = root == rank_;
    if (is_root) {
        PG_TRY(checkBuffer(recv_buffer, bytes, "receive buffer"));
    }
    PG_TRY(checkReduction(datatype, op, true));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    return worker_->putTaskCpu(
        OpType::Reduce, bytes, root, meta_, failed_ranks_hint,
        [=](void* dst, size_t pos, size_t size) {
            std::memcpy(dst, static_cast<const char*>(send_buffer) + pos, size);
        },
        [=, this](void* src, size_t pos, size_t size) {
            if (!is_root) return;
            std::memset(static_cast<char*>(recv_buffer) + pos, 0, size);
            launchReduceCpu(recv_buffer, datatype, pos, size, src, active_size,
                            op, meta_->activeRanks);
        });
}

PGResult<void> MooncakeCommunicator::reduceGpu(const void* send_buffer,
                                               void* recv_buffer, size_t count,
                                               DataType datatype, ReduceOp op,
                                               int root, cudaStream_t stream,
                                               int32_t* failed_ranks_hint,
                                               size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(!is_cpu_, "reduceGpu requires a GPU communicator");
    PG_TRY(checkOpState(OpType::Reduce));
    PG_TRY(auto bytes, getByteCount(count, datatype));
    PG_TRY(checkRoot(root, max_group_size_, "reduce"));
    PG_TRY(checkBuffer(send_buffer, bytes, "send buffer"));
    const bool is_root = root == rank_;
    if (is_root) {
        PG_TRY(checkBuffer(recv_buffer, bytes, "receive buffer"));
    }
    PG_TRY(checkReduction(datatype, op, false));
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    worker_->putTaskCuda(
        OpType::Reduce, bytes, root, meta_, stream, failed_ranks_hint,
        [=](void* dst, size_t pos, size_t size, cudaStream_t enqueue_stream) {
            copyDeviceToDevice(dst, static_cast<const char*>(send_buffer) + pos,
                               size, enqueue_stream);
        },
        [=, this](void* src, size_t pos, size_t size,
                  cudaStream_t enqueue_stream) {
            if (!is_root) return;
            PG_ASSERT_CUDA(
                cudaMemsetAsync(static_cast<char*>(recv_buffer) + pos, 0, size,
                                enqueue_stream));
            launchReduceKernel(recv_buffer, datatype, pos, size, src,
                               active_size, op, meta_->activeRanksDevice,
                               enqueue_stream);
        });
    return {};
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::gatherCpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    int root, int32_t* failed_ranks_hint, size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(is_cpu_, "gatherCpu requires a CPU communicator");
    PG_TRY(checkOpState(OpType::Gather));
    PG_TRY(auto send_bytes, getByteCount(count, datatype));
    PG_TRY(checkRoot(root, max_group_size_, "gather"));
    PG_TRY(checkBuffer(send_buffer, send_bytes, "send buffer"));
    const bool is_root = root == rank_;
    if (is_root) {
        PG_TRY(checkBuffer(recv_buffer, send_bytes, "receive buffer"));
    }
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    return worker_->putTaskCpu(
        OpType::Gather, send_bytes, root, meta_, failed_ranks_hint,
        [=](void* dst, size_t pos, size_t size) {
            std::memcpy(dst, static_cast<const char*>(send_buffer) + pos, size);
        },
        [=, this](void* src, size_t pos, size_t size) {
            if (!is_root) return;
            copyPeerSlicesCpu(static_cast<char*>(recv_buffer) + pos, send_bytes,
                              src, size, size, active_size, meta_->activeRanks);
        });
}

PGResult<void> MooncakeCommunicator::gatherGpu(const void* send_buffer,
                                               void* recv_buffer, size_t count,
                                               DataType datatype, int root,
                                               cudaStream_t stream,
                                               int32_t* failed_ranks_hint,
                                               size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(!is_cpu_, "gatherGpu requires a GPU communicator");
    PG_TRY(checkOpState(OpType::Gather));
    PG_TRY(auto send_bytes, getByteCount(count, datatype));
    PG_TRY(checkRoot(root, max_group_size_, "gather"));
    PG_TRY(checkBuffer(send_buffer, send_bytes, "send buffer"));
    const bool is_root = root == rank_;
    if (is_root) {
        PG_TRY(checkBuffer(recv_buffer, send_bytes, "receive buffer"));
    }
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    worker_->putTaskCuda(
        OpType::Gather, send_bytes, root, meta_, stream, failed_ranks_hint,
        [=](void* dst, size_t pos, size_t size, cudaStream_t enqueue_stream) {
            copyDeviceToDevice(dst, static_cast<const char*>(send_buffer) + pos,
                               size, enqueue_stream);
        },
        [=, this](void* src, size_t pos, size_t size,
                  cudaStream_t enqueue_stream) {
            if (!is_root) return;
            copyPeerSlicesDevice(static_cast<char*>(recv_buffer) + pos,
                                 send_bytes, src, size, size, active_size,
                                 meta_->activeRanks, enqueue_stream);
        });
    return {};
}

PGResult<std::unique_ptr<WorkCompletion>> MooncakeCommunicator::scatterCpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    int root, int32_t* failed_ranks_hint, size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(is_cpu_, "scatterCpu requires a CPU communicator");
    PG_TRY(checkOpState(OpType::Scatter));
    PG_TRY(auto recv_bytes, getByteCount(count, datatype));
    PG_TRY(checkRoot(root, max_group_size_, "scatter"));
    PG_TRY(checkBuffer(recv_buffer, recv_bytes, "receive buffer"));
    const bool is_root = root == rank_;
    if (is_root) {
        PG_TRY(checkBuffer(send_buffer, recv_bytes, "send buffer"));
    }
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    return worker_->putTaskCpu(
        OpType::Scatter, recv_bytes, root, meta_, failed_ranks_hint,
        [=, this](void* dst, size_t pos, size_t size) {
            if (!is_root) return;
            copyPeerSlicesCpu(
                dst, size, static_cast<const char*>(send_buffer) + pos,
                recv_bytes, size, active_size, meta_->activeRanks);
        },
        [=](void* src, size_t pos, size_t size) {
            std::memcpy(static_cast<char*>(recv_buffer) + pos, src, size);
        });
}

PGResult<void> MooncakeCommunicator::scatterGpu(
    const void* send_buffer, void* recv_buffer, size_t count, DataType datatype,
    int root, cudaStream_t stream, int32_t* failed_ranks_hint,
    size_t failed_ranks_hint_count) {
    PG_VALIDATE_STATE(!is_cpu_, "scatterGpu requires a GPU communicator");
    PG_TRY(checkOpState(OpType::Scatter));
    PG_TRY(auto recv_bytes, getByteCount(count, datatype));
    PG_TRY(checkRoot(root, max_group_size_, "scatter"));
    PG_TRY(checkBuffer(recv_buffer, recv_bytes, "receive buffer"));
    const bool is_root = root == rank_;
    if (is_root) {
        PG_TRY(checkBuffer(send_buffer, recv_bytes, "send buffer"));
    }
    PG_TRY(
        initializeFailedRanksHint(failed_ranks_hint, failed_ranks_hint_count));
    const int active_size = getSize();
    worker_->putTaskCuda(
        OpType::Scatter, recv_bytes, root, meta_, stream, failed_ranks_hint,
        [=, this](void* dst, size_t pos, size_t size,
                  cudaStream_t enqueue_stream) {
            if (!is_root) return;
            copyPeerSlicesDevice(dst, size,
                                 static_cast<const char*>(send_buffer) + pos,
                                 recv_bytes, size, active_size,
                                 meta_->activeRanks, enqueue_stream);
        },
        [=](void* src, size_t pos, size_t size, cudaStream_t enqueue_stream) {
            copyDeviceToDevice(static_cast<char*>(recv_buffer) + pos, src, size,
                               enqueue_stream);
        });
    return {};
}

PGResult<void> MooncakeCommunicator::shutdown() {
    if (shutdown_requested_) return {};
    std::optional<GpuDeviceGuard> device_guard;
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    const bool has_device_collective = static_cast<bool>(device_collective_);
#else
    constexpr bool has_device_collective = false;
#endif
    const bool has_device_state =
        !is_cpu_ &&
        (active_ranks_mirror_stream_.has_value() || has_device_collective ||
         send_buffer_[0] || recv_buffer_[0] || worker_ || p2p_proxy_ || meta_);
    if (has_device_state) {
        PG_TRY(device_guard, GpuDeviceGuard::create(device_index_));
    }
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    if (device_collective_) {
        PG_TRY(device_collective_->shutdown());
    }
#endif
    shutdown_requested_ = true;
    // Remove this communicator from AgentHost's callback lookup before teardown
    // so a concurrent ViewUpdate cannot call into it. Keep the group registered
    // locally and at the Coordinator while worker tasks are draining because
    // their failure path may still call syncAfterFailure().
    if (isValidGroup()) agent_.detachCommunicator(meta_->group_id);
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    // Detaching waits for already queued Agent callbacks, so none can retain
    // or enter the Runtime while it is being destroyed.
    device_collective_.reset();
#endif

    // If we encounter any hung operations, don't release resources to avoid a
    // potential crash. Instead, allow those resources to leak and rely on the
    // OS to reclaim them later.
    bool has_hung_operation = false;

    // Phase 1: Drain P2P tasks.
    if (p2p_device_worker_ && p2p_proxy_) {
        p2p_device_worker_->removeProxy(p2p_proxy_);
        has_hung_operation |= !p2p_proxy_->drainTasks();
    }
    // Phase 2: Drain collective tasks for this communicator.
    const bool collectives_drained =
        !worker_ || !meta_ || worker_->drainTasks(meta_.get());
    has_hung_operation |= !collectives_drained;
    // Phase 3: Device synchronization.
    if (has_device_state && !has_hung_operation) cudaDeviceSynchronize();

    // Phase 4: Release resources.
    if (has_hung_operation && p2p_proxy_) p2p_proxy_->abandonResources();

    // The device is idle, so no peer copy can still store through a mapping.
    // A hung operation might, so its mappings are leaked instead.
    if (!has_hung_operation) peer_mappings_.release();

    if (collectives_drained && meta_) meta_->localSync = nullptr;

    if (!has_hung_operation && meta_) {
        for (size_t index = 0; index < 2; ++index) {
            context_.engine->unregisterLocalMemory(
                cpu_sync_send_region_[index]);
            context_.engine->unregisterLocalMemory(
                cpu_sync_recv_region_[index]);
            context_.engine->unregisterLocalMemory(send_buffer_[index]);
            context_.engine->unregisterLocalMemory(recv_buffer_[index]);
            if (is_cpu_) {
                delete[] cpu_sync_send_region_[index];
            } else {
                cudaFreeHost(cpu_sync_send_region_[index]);
            }
            delete[] cpu_sync_recv_region_[index];
            if (is_cpu_) {
                std::free(send_buffer_[index]);
                std::free(recv_buffer_[index]);
            } else {
                cudaFree(send_buffer_[index]);
                cudaFree(recv_buffer_[index]);
            }
        }
        delete[] meta_->maybeActivatable;
        if (is_cpu_) {
            delete[] meta_->activeRanks;
        } else {
            cudaFreeHost(meta_->activeRanks);
        }
        meta_->activeRanks = nullptr;
        meta_->activeRanksDevice = nullptr;
        meta_->maybeActivatable = nullptr;
        meta_->peerReplacedAt = nullptr;
    }
    if (!has_hung_operation && active_ranks_mirror_staging_) {
        cudaFreeHost(active_ranks_mirror_staging_);
        active_ranks_mirror_staging_ = nullptr;
    }
    // Prevent zombie P2PProxy workers from dereferencing this communicator
    // after destruction. Must happen after drainTasks so in-flight failures can
    // still be reported during shutdown.
    if (meta_) {
        meta_->communicator = nullptr;
        meta_->peerMappings = nullptr;
    }

    // The data-plane teardown has finished. Remove the group from the local
    // Agent and notify the Coordinator that this rank has left it.
    if (isValidGroup()) {
        PG_TRY(agent_.unregisterGroup(meta_->group_id));
    }
    return {};
}

std::vector<int32_t> MooncakeCommunicator::getActiveRanks() const {
    std::vector<int32_t> result(max_group_size_, 0);
    if (!meta_ || !meta_->activeRanks) return result;
    for (int index = 0; index < max_group_size_; ++index) {
        result[index] = meta_->activeRanks[index] ? 1 : 0;
    }
    return result;
}

PGResult<void> MooncakeCommunicator::syncActiveRanksMirror() const {
    if (!active_ranks_mirror_) return {};
    // The mirror is InGroupRank-indexed, in the same order as the caller-owned
    // storage.
    const size_t bytes = max_group_size_ * sizeof(int32_t);
    if (active_ranks_mirror_is_device_) {
        PG_VALIDATE_STATE(active_ranks_mirror_staging_ &&
                              active_ranks_mirror_stream_.has_value(),
                          "device active-ranks mirror staging is unavailable");
        for (int index = 0; index < max_group_size_; ++index) {
            active_ranks_mirror_staging_[index] =
                meta_ && meta_->activeRanks && meta_->activeRanks[index] ? 1
                                                                         : 0;
        }
        PG_TRY(auto device_guard,
               GpuDeviceGuard::create(active_ranks_mirror_device_index_));
        PG_TRY_CUDA(cudaMemcpyAsync(
            active_ranks_mirror_, active_ranks_mirror_staging_, bytes,
            cudaMemcpyHostToDevice, active_ranks_mirror_stream_.value().get()));
        // Outside same-device kernel recovery, complete this independent
        // mirror stream before publishing the new GroupView epoch.
        PG_TRY(active_ranks_mirror_stream_.value().synchronizeIndependent());
    } else {
        auto active_ranks = getActiveRanks();
        std::memcpy(active_ranks_mirror_, active_ranks.data(), bytes);
    }
    return {};
}

int MooncakeCommunicator::getNumSyncedRanks() const {
    if (!meta_ || !meta_->maybeActivatable) return 0;
    int count = 0;
    for (int index = 0; index < max_group_size_; ++index) {
        if (meta_->maybeActivatable[index]) ++count;
    }
    return count;
}

PGResult<void> MooncakeCommunicator::checkValidGroup(
    const char* operation) const {
    PG_VALIDATE_STATE(!shutdown_requested_, "communicator is shutting down");
    if (!isValidGroup()) {
        return makePGError(
            PGErrorCode::NotSupported,
            std::string(operation) +
                " is unavailable because this communicator is invalid");
    }
    return {};
}

PGResult<std::vector<bool>> MooncakeCommunicator::getPeerState(
    const std::vector<int>& ranks) const {
    PG_TRY(checkValidGroup("getPeerState"));
    std::vector<bool> result;
    result.reserve(ranks.size());
    for (const int rank : ranks) {
        PG_VALIDATE_ARG(rank >= 0 && rank < max_group_size_,
                        "peer rank is out of range");
        result.push_back(meta_->maybeActivatable[rank]);
    }
    return result;
}

PGResult<ProposeViewUpdateResponse> MooncakeCommunicator::activateRanks(
    const std::vector<int>& ranks) {
    PG_TRY(checkValidGroup("activateRanks"));
    for (const int rank : ranks) {
        PG_VALIDATE_ARG(rank >= 0 && rank < max_group_size_,
                        "rank to activate is out of range");
    }
    std::vector<InGroupRank> local_ranks(ranks.begin(), ranks.end());
    auto result = agent_.proposeActivate(meta_->group_id, local_ranks);
    if (!result.has_value()) {
        return makePGError(std::move(result).error());
    }
    if (result.value().status == ProposalStatus::Rejected) {
        LOG(WARNING) << "MooncakeCommunicator: activateRanks rejected: "
                     << result.value().reject_reason;
    }
    return result;
}

PGResult<ProposeViewUpdateResponse> MooncakeCommunicator::deactivateRanks(
    const std::vector<int>& ranks) {
    PG_TRY(checkValidGroup("deactivateRanks"));
    for (const int rank : ranks) {
        PG_VALIDATE_ARG(rank >= 0 && rank < max_group_size_,
                        "rank to deactivate is out of range");
    }
    std::vector<InGroupRank> local_ranks(ranks.begin(), ranks.end());
    auto result = agent_.proposeDeactivate(meta_->group_id, local_ranks);
    if (!result.has_value()) {
        return makePGError(std::move(result).error());
    }
    if (result.value().status == ProposalStatus::Rejected) {
        LOG(WARNING) << "MooncakeCommunicator: deactivateRanks rejected: "
                     << result.value().reject_reason;
    }
    return result;
}

PGResult<void> MooncakeCommunicator::joinGroup() {
    PG_TRY(checkValidGroup("joinGroup"));
    auto mode = meta_->extensionMode.load(std::memory_order_acquire);
    const bool is_initial_join = mode == CollectiveExtensionState::Isolated;
    const bool is_inplace_rejoin =
        mode == CollectiveExtensionState::Normal && !meta_->activeRanks[rank_];
    PG_VALIDATE_STATE(is_initial_join || is_inplace_rejoin,
                      "joinGroup requires an isolated or inactive rank");
    // Stop admitting operations before advertising readiness.
    meta_->extensionMode.store(CollectiveExtensionState::Quiescing,
                               std::memory_order_release);
    if (!p2p_proxy_->drainTasks()) {
        return makePGError(PGErrorCode::Timeout,
                           "timed out draining join preparation P2P tasks for "
                           "rank " +
                               std::to_string(meta_->globalRank));
    }
    if (!worker_->drainTasks(meta_.get())) {
        return makePGError(
            PGErrorCode::Timeout,
            "timed out draining join preparation collectives for rank " +
                std::to_string(meta_->globalRank));
    }
    // Auto-deactivation removes the old endpoint from the GroupView. The
    // process and its registered buffers are still alive, so republish the
    // current endpoint under a fresh endpoint epoch before declaring ready.
    if (is_inplace_rejoin) {
        PG_TRY(agent_.publishLocalEndpoint(buildEndpointMetadata()));
    }
    PG_TRY(agent_.confirmReadyForActivation(meta_->group_id));
    // Block until the Coordinator activates this rank in the group.
    PG_TRY(agent_.waitUntilRankActive(meta_->group_id, meta_->globalRank,
                                      std::chrono::seconds(300)));
    const bool normal_and_active =
        meta_->extensionMode.load(std::memory_order_acquire) ==
            CollectiveExtensionState::Normal &&
        meta_->activeRanks[rank_];
    PG_ASSERT(normal_and_active, "Bad waitUntilRankActive");
    LOG(INFO) << "joinGroup rank=" << meta_->globalRank
              << " group=" << meta_->group_id << " activated";
    // As after initialize(): map the peers now, so that a collective first
    // issued under a stream capture can still use peer copies.
    peer_mappings_.refresh();
    return {};
}

uint64_t MooncakeCommunicator::getCurrentEpoch() const {
    return meta_ ? meta_->epoch.load(std::memory_order_acquire) : 0;
}

PGResult<SyncAfterFailureResponse> MooncakeCommunicator::syncAfterFailure() {
    PG_TRY(checkValidGroup("syncAfterFailure"));
    PG_TRY(auto response, agent_.syncAfterFailure(meta_->group_id));
    return response;
}

void MooncakeCommunicator::applyGroupState(
    const GroupView& view, const std::vector<RankState>& rank_states,
    const std::vector<uint64_t>& rank_epochs,
    const std::vector<bool>& activatable) {
    if (!meta_) return;

    // Ignore stale views that arrive out of order
    auto current_epoch = meta_->epoch.load(std::memory_order_acquire);
    if (view.epoch < current_epoch) {
        return;
    }

    // Retire the mapping of a peer that exports new buffers before activeRanks
    // can admit that peer: the worker reads a peer's active bit and then its
    // retire version before it trusts a peer copy to it. The fence keeps the
    // retirement ahead of the plain writes of activeRanks below. This makes no
    // CUDA call; the next issuing thread opens the new mappings.
    peer_mappings_.updatePeers(view);
    std::atomic_thread_fence(std::memory_order_release);

    bool epoch_changed = current_epoch != view.epoch;
    PG_ASSERT(is_cpu_ || view.status == GroupStatus::Bootstrapping ||
                  view.gpu_collective_backend.has_value(),
              "non-bootstrapping GPU GroupView has no collective backend");

    // An authoritative view in which self is Active is the common commit point
    // for enabling normal collective execution:
    //
    //   founding ranks: Isolated  -> Normal
    //   joining ranks:  Quiescing -> Normal
    //
    // A non-Active view deliberately does not determine the local mode. A new
    // joiner must remain Isolated until joinGroup is called; a joiner awaiting
    // activation must remain Quiescing; and an auto-deactivated communicator
    // must remain Normal so its inactive self bit makes the next collective
    // fail fast.
    auto mode = meta_->extensionMode.load(std::memory_order_acquire);
    auto next_mode = mode;
    const bool self_active = view.members[meta_->globalRank].isActive();
    if (self_active) {
        next_mode = CollectiveExtensionState::Normal;
    }

    // An isolated joiner uses the resolved group backend with a local-only
    // Plan. This lets a CUDA Graph captured before activation keep the same
    // kernel after activation; a later GroupView changes only the
    // device-resident Plan.
    auto effective_gpu_collective_backend = GpuCollectiveBackend::Legacy;
    if (!is_cpu_ && view.gpu_collective_backend.has_value() &&
        (self_active || next_mode != CollectiveExtensionState::Normal)) {
        effective_gpu_collective_backend = *view.gpu_collective_backend;
    }

    if (!is_cpu_ && self_active && epoch_changed &&
        view.gpu_collective_backend.has_value() &&
        preferred_gpu_collective_backend_.has_value() &&
        view.gpu_collective_backend != preferred_gpu_collective_backend_) {
        LOG(WARNING) << "[PG] Local GPU collective backend preference was "
                        "overridden"
                     << " group=" << view.group_id
                     << " rank=" << meta_->globalRank << " preferred="
                     << gpuCollectiveBackendName(
                            *preferred_gpu_collective_backend_)
                     << " selected="
                     << gpuCollectiveBackendName(*view.gpu_collective_backend)
                     << " epoch=" << view.epoch;
    }

    PG_ASSERT(
        static_cast<int32_t>(view.rank_order.size()) <= meta_->maxGroupSize,
        "Bad group view");

    // Preserve stable in-group rank slots: activeSize is the upper bound of the
    // active rank space, not the number of set bits. For example, an active
    // mask of [true, false, true] has activeSize == 3.
    int active_size = 0;
    for (size_t local_rank = 0; local_rank < view.rank_order.size();
         ++local_rank) {
        const auto global_rank = view.rank_order[local_rank];
        if (view.members[global_rank].isActive()) {
            active_size = static_cast<int>(local_rank) + 1;
        }
    }

    std::vector<bool> previous_active_ranks(meta_->maxGroupSize);
    for (int local_rank = 0; local_rank < meta_->maxGroupSize; ++local_rank) {
        previous_active_ranks[local_rank] = meta_->activeRanks[local_rank];
    }

    // A rank being admitted counts a half's runs from zero, so every rank
    // restarts the counts at this view. A view that only removes ranks does not
    // restart them: it lands between chunks, the ranks that stay can be one run
    // apart when they apply it, and they must not pick different flag sets.
    if (next_mode == CollectiveExtensionState::Normal) {
        const bool self_admitted =
            self_active && (mode != CollectiveExtensionState::Normal ||
                            !previous_active_ranks[rank_]);
        bool any_admitted = self_admitted;
        for (size_t local_rank = 0; local_rank < view.rank_order.size();
             ++local_rank) {
            const auto global_rank = view.rank_order[local_rank];
            any_admitted |= view.members[global_rank].isActive() &&
                            !previous_active_ranks[local_rank];
        }
        if (any_admitted) {
            // Founders become active at registration, before publishing
            // endpoints. Every later admission reuses run numbers, so new
            // runs must ignore the founding inbox, even on surviving ranks.
            const bool retire_local_sync =
                mode != CollectiveExtensionState::Isolated;
            if (meta_->localSync && retire_local_sync) {
                local_sync_->retireAll();
            }
            // A rank admitted here took no part in the runs before, and a peer
            // may still be reading some of them. It learns how many reads the
            // peer must reach first from the runs the peer had started when
            // it applied this view, which the restart of the counts hands
            // over. A view's epoch is never 0.
            const uint32_t tag = static_cast<uint32_t>(view.epoch);
            auto& counts =
                reinterpret_cast<HalfSendSync*>(cpu_sync_send_region_[0])
                    ->readCounts;
            for (int half = 0; half < 2; ++half) {
                admission_half_runs_[half] += resetBufferHalfRun(
                    meta_->bufferHalfRuns[half], retire_local_sync);
                std::atomic_ref<uint64_t>(counts.admissionHalfRuns[half])
                    .store(syncFlagWord(tag, admission_half_runs_[half]),
                           std::memory_order_release);
            }
            // The founding members of a group take part in all its runs.
            if (self_admitted && mode != CollectiveExtensionState::Isolated) {
                meta_->admissionTag.store(tag, std::memory_order_release);
            }
        }
    }

    if (meta_->localSync) local_sync_->updatePeers(view, rank_epochs);

    // The execution mode determines the effective active ranks consumed by
    // kernels. Isolated and Quiescing use a local-only mask; Normal follows the
    // Coordinator's committed membership view.
    switch (next_mode) {
        case CollectiveExtensionState::Isolated:
        case CollectiveExtensionState::Quiescing:
            for (int local_rank = 0; local_rank < meta_->maxGroupSize;
                 ++local_rank) {
                meta_->activeRanks[local_rank] = local_rank == rank_;
            }
            break;
        case CollectiveExtensionState::Normal:
            for (int local_rank = 0; local_rank < meta_->maxGroupSize;
                 ++local_rank) {
                meta_->activeRanks[local_rank] = false;
            }
            for (size_t local_rank = 0; local_rank < view.rank_order.size();
                 ++local_rank) {
                const auto global_rank = view.rank_order[local_rank];
                meta_->activeRanks[local_rank] =
                    view.members[global_rank].isActive();
            }
            break;
    }

    // Only a change in execution mode or effective participants starts a new
    // collective taskCount. Endpoint, AwaitingActivation updates, ... keep the
    // current taskCount even though they advance the view epoch.
    bool reset_task_count = next_mode != mode;
    for (int local_rank = 0; local_rank < meta_->maxGroupSize; ++local_rank) {
        reset_task_count |=
            previous_active_ranks[local_rank] != meta_->activeRanks[local_rank];
    }
    if (reset_task_count) meta_->taskCount = 0;

    // Rank order and endpoint metadata.
    for (size_t local_rank = 0; local_rank < view.rank_order.size();
         ++local_rank) {
        // rank order
        meta_->rank_order[local_rank] = view.rank_order[local_rank];
        const auto global_rank = view.rank_order[local_rank];

        const auto& member = view.members[global_rank];
        if (member.endpoint.has_value()) {
            meta_->segmentInfos[local_rank] = *member.endpoint;
        }
    }

    // Rank states
    for (size_t i = 0; i < rank_states.size(); ++i) {
        meta_->rankStates[i] = rank_states[i];
    }
    for (size_t i = 0; i < rank_epochs.size(); ++i) {
        meta_->rankEpochs[i] = rank_epochs[i];
    }

    // Best-effort Activatable
    for (size_t i = 0; i < activatable.size(); ++i) {
        meta_->maybeActivatable[i] = activatable[i];
    }

    // Publish the rank-space extent after the corresponding data-plane state.
    // getSize() reads this from the application thread.
    meta_->activeSize.store(active_size, std::memory_order_release);

#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    if (effective_gpu_collective_backend == GpuCollectiveBackend::New) {
        switch (next_mode) {
            case CollectiveExtensionState::Isolated:
            case CollectiveExtensionState::Quiescing:
                PG_ASSERT_OK(device_collective_->useLocalOnly(view));
                break;
            case CollectiveExtensionState::Normal:
                PG_ASSERT_OK(device_collective_->applyGroupView(view));
                break;
        }
    }
#endif

    // Decide who updates a same-device mirror after the runtime's host state
    // includes this view. Recovery uses the resident kernel to avoid
    // synchronizing a CUDA copy while that kernel waits for the host.
    bool mirror_update_in_kernel = false;
    if (active_ranks_mirror_ && active_ranks_mirror_is_device_ &&
        active_ranks_mirror_device_index_ == device_index_) {
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
        if (effective_gpu_collective_backend == GpuCollectiveBackend::New) {
            mirror_update_in_kernel = device_collective_->hasPendingRecovery();
        }
#endif
        if (!mirror_update_in_kernel && worker_) {
            mirror_update_in_kernel =
                worker_->hasPendingActiveRanksMirrorUpdate(meta_.get());
        }
    }
    if (!mirror_update_in_kernel) {
        PG_ASSERT_OK(syncActiveRanksMirror());
    }

    gpu_collective_backend_ = effective_gpu_collective_backend;

    // Publish epoch AFTER all data-plane state (activeRanks, segmentInfos,
    // etc.) is updated.  This ensures that a thread observing the new epoch via
    // getCurrentEpoch() (acquire) sees the complete membership state.
    if (epoch_changed) {
        meta_->epoch.store(view.epoch, std::memory_order_release);
    }

    if (next_mode != mode) {
        meta_->extensionMode.store(next_mode, std::memory_order_release);
    }
}

void MooncakeCommunicator::applyRankStateUpdate(GlobalRank rank,
                                                InGroupRank in_group_rank,
                                                RankState state,
                                                uint64_t rank_epoch,
                                                bool activatable) {
    if (!meta_) return;
    PG_ASSERT(rank >= 0 && rank < kMaxNumRanks, "Bad global rank");
    PG_ASSERT(in_group_rank >= 0 && in_group_rank < meta_->maxGroupSize,
              "Bad in-group rank");

    if (meta_->localSync && (state != RankState::Healthy ||
                             rank_epoch != meta_->rankEpochs[rank])) {
        local_sync_->invalidatePeer(in_group_rank);
    }
    meta_->rankStates[rank] = state;
    meta_->rankEpochs[rank] = rank_epoch;
    meta_->maybeActivatable[in_group_rank] = activatable;
}

void MooncakeCommunicator::onPeerLinkReset(InGroupRank peer) {
    if (shutdown_requested_) return;
    if (p2p_proxy_) p2p_proxy_->resetPeerState(peer);
    if (peer >= 0 && peer < max_group_size_) {
        if (meta_->localSync) local_sync_->invalidatePeer(peer);
        meta_->segmentIDs[peer] = static_cast<TransferMetadata::SegmentID>(-1);
    }
}

void MooncakeCommunicator::refreshSegmentID(InGroupRank local) {
    if (local < 0 || local >= max_group_size_) return;
    const auto handle =
        context_.link_manager.resolvePeer(meta_->rank_order[local]);
    meta_->segmentIDs[local] =
        handle ? *handle : static_cast<TransferMetadata::SegmentID>(-1);
}

GroupEndpointPublication MooncakeCommunicator::buildEndpointMetadata() const {
    return GroupEndpointPublication{
        .group_id = meta_->group_id,
        .endpoint_info = meta_->segmentInfos[meta_->rank]};
}

}  // namespace mooncake
