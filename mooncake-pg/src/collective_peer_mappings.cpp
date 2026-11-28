#include "collective_peer_mappings.h"

#include <algorithm>
#include <cstring>
#include <fstream>
#include <string>
#include <utility>

#include <cuda_alike.h>
#include <glog/logging.h>
#include <transport/device/device_transport.h>

#include "gpu_runtime.h"

namespace mooncake {

#if defined(USE_CUDA)
namespace {

// The receive buffers are plain device allocations, which Transfer Engine
// exports as CUDA IPC handles. Those map only in processes on the same running
// kernel, and the kernel boot id identifies that kernel. Empty when it cannot
// be read, which disables peer copies.
const std::string& localHostId() {
    static const std::string host_id = [] {
        std::ifstream file("/proc/sys/kernel/random/boot_id");
        std::string value;
        std::getline(file, value);
        return value;
    }();
    return host_id;
}

// True when a CUDA query succeeded. A failed one leaves its error as the
// thread's last error, which a later launch check would report, so it is
// cleared here, as the device P2P API does for its own calls.
bool succeeded(cudaError_t error) {
    if (error == cudaSuccess) return true;
    (void)cudaGetLastError();
    return false;
}

// Takes the visible GPUs that `device_index` reaches with peer access as the
// targets of peer copies. With `nvlink_only` they also need native atomics,
// which tell NVLink from PCIe; a copy itself makes only plain stores and
// system-scope fences. The device backend scans for the peers of its LL
// protocol the same way (P2pRoute::create()), but its P2P route maps peers
// without this filter.
bool findCopyPeers(int device_index, bool nvlink_only, DeviceUUID& self,
                   std::vector<DeviceUUID>& peers) {
    cudaDeviceProp properties{};
    static_assert(sizeof(properties.uuid.bytes) == sizeof(DeviceUUID));
    int device_count = 0;
    if (!succeeded(cudaGetDeviceProperties(&properties, device_index)) ||
        !succeeded(cudaGetDeviceCount(&device_count))) {
        return false;
    }
    std::memcpy(self.data(), properties.uuid.bytes, self.size());
    for (int peer = 0; peer < device_count; ++peer) {
        if (peer == device_index) continue;
        int accessible = 0;
        int native_atomics = 0;
        if (!succeeded(
                cudaDeviceCanAccessPeer(&accessible, device_index, peer)) ||
            !accessible ||
            (nvlink_only &&
             (!succeeded(cudaDeviceGetP2PAttribute(
                  &native_atomics, cudaDevP2PAttrNativeAtomicSupported,
                  device_index, peer)) ||
              !native_atomics)) ||
            !succeeded(cudaGetDeviceProperties(&properties, peer))) {
            continue;
        }
        DeviceUUID uuid;
        std::memcpy(uuid.data(), properties.uuid.bytes, uuid.size());
        peers.push_back(uuid);
    }
    return true;
}

}  // namespace
#endif

CollectivePeerMappings::CollectivePeerMappings() = default;

CollectivePeerMappings::~CollectivePeerMappings() {
    for (auto& mapping : retired_) (void)mapping.release();
    for (auto& slot : slots_) {
        for (auto& mapping : slot.mappings) (void)mapping.release();
    }
}

void CollectivePeerMappings::initialize(int device_index, InGroupRank self_rank,
                                        void* recv_buffer0, void* recv_buffer1,
                                        size_t buffer_size, bool nvlink_only) {
#if defined(USE_CUDA)
    const std::string& host_id = localHostId();
    if (host_id.empty()) {
        LOG(WARNING) << "[PG] Cannot read the kernel boot id; collective "
                        "chunks use Transfer Engine for every peer";
        return;
    }

    // An export describes memory on the current device.
    auto device_guard = GpuDeviceGuard::create(device_index);
    if (!device_guard.has_value()) {
        LOG(WARNING) << "[PG] Cannot select GPU " << device_index
                     << " to export the collective receive buffers ("
                     << device_guard.error().message
                     << "); collective chunks use Transfer Engine for every "
                        "peer";
        return;
    }
    DeviceUUID device_uuid{};
    std::vector<DeviceUUID> copy_peers;
    if (!findCopyPeers(device_index, nvlink_only, device_uuid, copy_peers)) {
        LOG(WARNING) << "[PG] Cannot query the peer GPUs of GPU "
                     << device_index
                     << "; collective chunks use Transfer Engine for every "
                        "peer";
        return;
    }
    Handles handles;
    for (void* buffer : {recv_buffer0, recv_buffer1}) {
        auto handle = device::exportP2pMemory(buffer, buffer_size);
        if (handle.empty()) {
            LOG(WARNING) << "[PG] Cannot export a collective receive buffer "
                            "for peer access; collective chunks use Transfer "
                            "Engine for every peer";
            return;
        }
        handles.push_back(std::move(handle));
    }

    constexpr size_t kReplacedAtBytes = kMaxNumRanks * sizeof(uint64_t);
    void* replaced_at_host = nullptr;
    void* replaced_at_device = nullptr;
    auto error =
        cudaHostAlloc(&replaced_at_host, kReplacedAtBytes, cudaHostAllocMapped);
    if (error == cudaSuccess) {
        error =
            cudaHostGetDevicePointer(&replaced_at_device, replaced_at_host, 0);
        if (error != cudaSuccess) cudaFreeHost(replaced_at_host);
    }
    if (error != cudaSuccess) {
        (void)cudaGetLastError();
        LOG(WARNING) << "[PG] Cannot allocate the peer-copy versions ("
                     << cudaGetErrorString(error)
                     << "); collective chunks use Transfer Engine for every "
                        "peer";
        return;
    }
    std::memset(replaced_at_host, 0, kReplacedAtBytes);

    device_index_ = device_index;
    self_rank_ = self_rank;
    local_recv_buffers_[0] = recv_buffer0;
    local_recv_buffers_[1] = recv_buffer1;
    local_endpoint_ = CollectivePeerEndpoint{
        .host_id = host_id,
        .device_uuid = device_uuid,
        .recv_buffer_handles = std::move(handles),
    };
    copy_peers_ = std::move(copy_peers);
    replaced_at_host_ = static_cast<uint64_t*>(replaced_at_host);
    replaced_at_device_ = static_cast<const uint64_t*>(replaced_at_device);
    enabled_.store(true, std::memory_order_release);
#else
    (void)device_index;
    (void)self_rank;
    (void)recv_buffer0;
    (void)recv_buffer1;
    (void)buffer_size;
    (void)nvlink_only;
#endif
}

void CollectivePeerMappings::updatePeers(const GroupView& view) {
    if (!enabled()) return;
#if defined(USE_CUDA)
    std::array<Handles, kMaxNumRanks> exports;
    std::array<bool, kMaxNumRanks> has_endpoint{};
    const size_t slot_count =
        std::min(view.rank_order.size(), static_cast<size_t>(kMaxNumRanks));
    for (size_t peer = 0; peer < slot_count; ++peer) {
        const auto global_rank = view.rank_order[peer];
        if (global_rank < 0 ||
            static_cast<size_t>(global_rank) >= view.members.size()) {
            continue;
        }
        const auto& endpoint = view.members[global_rank].endpoint;
        if (!endpoint) continue;
        has_endpoint[peer] = true;
        if (!endpoint->collective_peer) continue;
        const auto& peer_export = *endpoint->collective_peer;
        if (peer_export.host_id != local_endpoint_.host_id) continue;
        if (std::find(copy_peers_.begin(), copy_peers_.end(),
                      peer_export.device_uuid) == copy_peers_.end()) {
            continue;
        }
        if (peer_export.recv_buffer_handles.size() != 2) continue;
        bool well_formed = true;
        for (const auto& handle : peer_export.recv_buffer_handles) {
            well_formed &= !handle.empty();
        }
        if (well_formed) exports[peer] = peer_export.recv_buffer_handles;
    }

    std::lock_guard<std::mutex> lock(state_mutex_);
    for (int peer = 0; peer < static_cast<int>(kMaxNumRanks); ++peer) {
        if (peer == self_rank_) continue;
        auto& slot = slots_[peer];
        slot.exported = std::move(exports[peer]);
        slot.has_endpoint = has_endpoint[peer];
        // An endpoint without the mapped buffers belongs to a new process or
        // communicator, even one exporting nothing this rank can map (another
        // host or a GPU this one does not copy to, an older build, or peer
        // copies disabled there). Without an endpoint, e.g. while the peer is
        // deactivated, the mapping is kept in case the same buffers come back.
        if (has_endpoint[peer] && !slot.mapped.empty() &&
            slot.exported != slot.mapped) {
            retireLocked(peer);
        }
        slot.usable = !slot.mapped.empty() && slot.exported == slot.mapped;
        if (!slot.exported.empty() && slot.mapped.empty() &&
            slot.exported != slot.failed &&
            slot.kept < kMaxKeptImportsPerPeer) {
            open_pending_.store(true, std::memory_order_release);
        }
    }
#else
    (void)view;
#endif
}

void CollectivePeerMappings::resolve(bool capturing,
                                     CollectivePeerTable& table) {
    table = CollectivePeerTable{};
    if (!enabled()) return;
    // Opening a mapping is not allowed during a stream capture; a captured
    // collective uses the open mappings and later eager calls open the rest.
    if (!capturing && open_pending_.load(std::memory_order_acquire)) {
        openRecordedPeers();
    }

    std::lock_guard<std::mutex> lock(state_mutex_);
    if (!enabled()) return;
    table.version = version_;
    table.replacedAt = replaced_at_device_;
    for (int peer = 0; peer < static_cast<int>(kMaxNumRanks); ++peer) {
        const auto& slot = slots_[peer];
        if (!slot.usable) continue;
        table.recvBuffers[peer][0] = slot.mappings[0]->address();
        table.recvBuffers[peer][1] = slot.mappings[1]->address();
    }
    table.recvBuffers[self_rank_][0] = local_recv_buffers_[0];
    table.recvBuffers[self_rank_][1] = local_recv_buffers_[1];
}

void CollectivePeerMappings::refresh() {
    if (enabled() && open_pending_.load(std::memory_order_acquire)) {
        openRecordedPeers();
    }
}

void CollectivePeerMappings::openRecordedPeers() {
#if defined(USE_CUDA)
    std::lock_guard<std::mutex> open_lock(open_mutex_);
    std::array<Handles, kMaxNumRanks> to_open;
    bool any = false;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (!enabled()) return;
        open_pending_.store(false, std::memory_order_relaxed);
        for (int peer = 0; peer < static_cast<int>(kMaxNumRanks); ++peer) {
            const auto& slot = slots_[peer];
            if (peer == self_rank_ || slot.exported.empty() ||
                !slot.mapped.empty() || slot.exported == slot.failed ||
                slot.kept >= kMaxKeptImportsPerPeer) {
                continue;
            }
            to_open[peer] = slot.exported;
            any = true;
        }
    }
    if (!any) return;

    // An import maps into the current device.
    auto device_guard = GpuDeviceGuard::create(device_index_);
    if (!device_guard.has_value()) {
        LOG(WARNING) << "[PG] Cannot select GPU " << device_index_
                     << " to map peer receive buffers: "
                     << device_guard.error().message;
        open_pending_.store(true, std::memory_order_release);
        return;
    }

    for (int peer = 0; peer < static_cast<int>(kMaxNumRanks); ++peer) {
        if (to_open[peer].empty()) continue;
        Mapping mappings[2];
        const bool opened = openPeer(peer, to_open[peer], mappings);
        std::lock_guard<std::mutex> lock(state_mutex_);
        auto& slot = slots_[peer];
        const bool current = slot.exported == to_open[peer];
        // Without an endpoint the peer may come back with the same buffers, so
        // the import becomes its mapping, as in updatePeers().
        if (opened && (current || !slot.has_endpoint)) {
            slot.mapped = std::move(to_open[peer]);
            slot.mappings[0] = std::move(mappings[0]);
            slot.mappings[1] = std::move(mappings[1]);
            slot.failed.clear();
            slot.usable = current;
            LOG(INFO) << "[PG] Collective chunks for same-host in-group rank "
                      << peer << " use peer copies";
            continue;
        }
        if (current) slot.failed = std::move(to_open[peer]);
        // Opened after the peer moved on, or only one of the two buffers: no
        // table holds it, but it is kept rather than closed.
        if (mappings[0] || mappings[1]) keepLocked(peer, mappings);
    }
#endif
}

bool CollectivePeerMappings::openPeer(InGroupRank peer, const Handles& handles,
                                      Mapping (&mappings)[2]) {
#if defined(USE_CUDA)
    for (size_t index = 0; index < 2; ++index) {
        mappings[index] = device::importP2pMemory(handles[index]);
        if (!mappings[index]) {
            LOG(WARNING) << "[PG] Cannot map the collective receive buffer of "
                            "same-host in-group rank "
                         << peer << "; its chunks use Transfer Engine";
            return false;
        }
    }
    return true;
#else
    (void)peer;
    (void)handles;
    (void)mappings;
    return false;
#endif
}

void CollectivePeerMappings::keepLocked(InGroupRank peer,
                                        Mapping (&mappings)[2]) {
    for (auto& mapping : mappings) {
        if (mapping) retired_.push_back(std::move(mapping));
    }
    if (++slots_[peer].kept == kMaxKeptImportsPerPeer) {
        LOG(WARNING) << "[PG] Collective chunks for same-host in-group rank "
                     << peer << " use Transfer Engine from now on: "
                     << kMaxKeptImportsPerPeer
                     << " of its mappings are kept until shutdown";
    }
}

void CollectivePeerMappings::retireLocked(InGroupRank peer) {
    auto& slot = slots_[peer];
    keepLocked(peer, slot.mappings);
    slot.mapped.clear();
    slot.usable = false;
    std::atomic_ref<uint64_t>(replaced_at_host_[peer])
        .store(++version_, std::memory_order_release);
}

void CollectivePeerMappings::release() noexcept {
    if (!enabled()) return;
#if defined(USE_CUDA)
    std::lock_guard<std::mutex> open_lock(open_mutex_);
    std::vector<Mapping> mappings;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        enabled_.store(false, std::memory_order_release);
        mappings.swap(retired_);
        for (auto& slot : slots_) {
            for (auto& mapping : slot.mappings) {
                if (mapping) mappings.push_back(std::move(mapping));
            }
            slot = PeerSlot{};
        }
    }
    // A mapping switches to its import device to close, so no device is
    // selected here.
    mappings.clear();
    cudaFreeHost(replaced_at_host_);
    replaced_at_host_ = nullptr;
    replaced_at_device_ = nullptr;
#endif
}

}  // namespace mooncake
