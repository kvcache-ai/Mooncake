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

#ifndef TENT_BAREX_TRANSPORT_H_
#define TENT_BAREX_TRANSPORT_H_

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "tent/common/status.h"
#include "tent/common/types.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/transport.h"

namespace accl {
namespace barex {
class XChannel;
class XConnector;
class XContext;
class XDevice;
class XListener;
class XSimpleMempool;
class XThreadpool;
}  // namespace barex
}  // namespace accl

namespace mooncake {
namespace tent {

// Empirically verified Alibaba PPU-ZW810E + vsolar_0 (SolarRDMA /
// alixpu_peermem) single-MR VRAM ceiling. Single ibv_reg_mr() > 64 MiB (e.g.
// 128 MiB) returns ENOMEM (BAREX_ERR_MR).
inline constexpr uint64_t kBarexDefaultMaxVramMrChunkBytes =
    64ULL * 1024ULL * 1024ULL;
inline constexpr uint64_t kBarexDefaultMaxCpuMrChunkBytes =
    64ULL * 1024ULL * 1024ULL;
inline constexpr uint64_t kBarexDefaultMaxSliceBytes =
    64ULL * 1024ULL * 1024ULL;

struct BarexParams {
    std::string bind_address;
    int listen_port = 0;  // 0 = auto-select in [17000, 35000]
    int thread_count = 4;
    int channels_per_peer = 2;
    uint64_t max_vram_mr_chunk_bytes = kBarexDefaultMaxVramMrChunkBytes;
    uint64_t max_cpu_mr_chunk_bytes = kBarexDefaultMaxCpuMrChunkBytes;
    uint64_t max_slice_bytes = kBarexDefaultMaxSliceBytes;
    uint64_t connect_timeout_ms = 5000;
    uint64_t quiesce_timeout_ms = 5000;
    bool reject_vmm_buffers = true;
};

struct BarexMrChunk {
    uint64_t addr = 0;
    uint64_t length = 0;
    // Per-NIC MR keys (keyed by Barex XDevice::GetId()).
    std::map<int, uint32_t> nic_lkeys;
    std::map<int, uint32_t> nic_rkeys;

    bool lookupLkey(int nic_id, uint32_t& out_lkey) const {
        auto it = nic_lkeys.find(nic_id);
        if (it != nic_lkeys.end()) {
            out_lkey = it->second;
            return true;
        }
        // Fallback only when Barex reports unknown nic_id (-1) on a single-NIC
        // host; multi-NIC hosts must match the exact NIC id.
        if (nic_id < 0 && nic_lkeys.size() == 1) {
            out_lkey = nic_lkeys.begin()->second;
            return true;
        }
        return false;
    }

    bool lookupRkey(int nic_id, uint32_t& out_rkey) const {
        auto it = nic_rkeys.find(nic_id);
        if (it != nic_rkeys.end()) {
            out_rkey = it->second;
            return true;
        }
        if (nic_id < 0 && nic_rkeys.size() == 1) {
            out_rkey = nic_rkeys.begin()->second;
            return true;
        }
        return false;
    }
};

struct BarexPeerNicInfo {
    int id = 0;
    std::string name;
};

struct BarexPeerAttr {
    std::string ip;
    int port = 0;
    std::vector<BarexPeerNicInfo> nics;
};

struct BarexBufferAttr {
    bool is_gpu = false;
    int device_id = 0;
    std::vector<BarexMrChunk> chunks;
};

struct BarexPlannedSpan {
    uint64_t local_addr = 0;
    uint64_t remote_addr = 0;
    uint64_t length = 0;
    uint32_t lkey = 0;
    uint32_t rkey = 0;
    int local_nic_id = 0;
    int remote_nic_id = 0;
    size_t local_chunk_idx = 0;
    size_t remote_chunk_idx = 0;
};

// Pure helpers (unit-testable without live Barex hardware).
std::string encodeBarexPeerAttr(const BarexPeerAttr& attr);
Status decodeBarexPeerAttr(const std::string& raw, BarexPeerAttr& attr);

std::string encodeBarexBufferAttr(const BarexBufferAttr& attr);
Status decodeBarexBufferAttr(const std::string& raw, uint64_t base_addr,
                             uint64_t total_length, BarexBufferAttr& attr);

Status planBarexTransferSpans(const std::vector<BarexMrChunk>& local_chunks,
                              const std::vector<BarexMrChunk>& remote_chunks,
                              uint64_t local_addr, uint64_t remote_addr,
                              uint64_t length, uint64_t max_slice_bytes,
                              int local_nic_id, int remote_nic_id,
                              std::vector<BarexPlannedSpan>& out_spans);

// Fail-closed CUDA VMM / expandable_segments validator:
// Returns Status::OK() ONLY when cuMemRetainAllocationHandle() returns
// CUDA_ERROR_INVALID_VALUE (confirming standard non-VMM cudaMalloc VRAM).
// Returns InvalidArgument on CUDA_SUCCESS (VMM detected) and CudaError on any
// unexpected driver error (e.g., CUDA_ERROR_NOT_PERMITTED / NOT_SUPPORTED).
Status validateCudaNonVmmAddress(const void* ptr);

using BarexBufferKey = std::pair<uint64_t, uint64_t>;  // (addr, length)

struct BarexLocalBuffer {
    uint64_t addr = 0;
    uint64_t length = 0;
    bool is_gpu = false;
    bool published = false;
    Permission perm = kGlobalReadWrite;
    int device_id = 0;
    std::vector<BarexMrChunk> chunks;
    std::vector<uint8_t> chunk_deregistered;
    std::atomic<uint64_t> active_ops{0};
    std::atomic<bool> deregistering{false};
    std::atomic<bool> quarantined{false};
    std::atomic<bool> deregister_deferred{false};
    std::atomic<bool> deregistered{false};
};

struct BarexManagedChannel {
    std::mutex op_mu;
    accl::barex::XChannel* raw = nullptr;
    std::atomic<bool> closed{false};
    std::atomic<bool> destroyed{false};
};

// Heap-allocated runtime core shared between BarexTransport and every armed
// Barex async callback. Eliminates raw `this` captures so late callbacks after
// a timeout-abandonment teardown can never dereference a destroyed transport.
struct BarexRuntimeCore {
    std::atomic<bool> shutting_down{false};
    std::atomic<uint64_t> inflight_ops{0};
    std::mutex drain_mu;
    std::condition_variable drain_cv;

    // Guards task->notify_progress() so no late Barex completion callback can
    // ever invoke a callback referencing a destroyed TransferEngineImpl* after
    // quiesce() returns (even on quiesce timeout).
    std::mutex notify_mu;
    bool notify_disabled{false};

    mutable std::shared_mutex mempool_mu;
    accl::barex::XSimpleMempool* mempool = nullptr;
    accl::barex::XThreadpool* client_threadpool = nullptr;
    std::vector<accl::barex::XContext*> client_contexts;
    accl::barex::XConnector* connector = nullptr;

    std::mutex inbound_channels_mu;
    std::unordered_set<accl::barex::XChannel*> inbound_channels;

    mutable std::shared_mutex buffers_mutex;
    // Sole source of truth keyed by (addr, length). Active, deregistering,
    // deferred, and quarantined records all live exclusively in `buffers` so
    // there are never duplicate records or double-DeregUserMr attempts.
    std::map<BarexBufferKey, std::shared_ptr<BarexLocalBuffer>> buffers;
    std::map<BarexBufferKey, bool> pending_registrations;

    bool deregisterBufferChunks(const std::shared_ptr<BarexLocalBuffer>& buf,
                                std::string& err_msg);
    bool hasOverlappingQuarantinedLocked(uint64_t addr, uint64_t length) const;
    std::vector<std::shared_ptr<BarexLocalBuffer>>
    findMatchingOrOverlappingQuarantinedLocked(uint64_t addr,
                                               uint64_t length) const;
    void releaseBufferPin(const std::shared_ptr<BarexLocalBuffer>& buf);
    void onInflightOpFinished();
    void destroyClientResourcesClean();
};

struct BarexTask {
    Request request;
    std::shared_ptr<BarexLocalBuffer> local_buf;
    std::shared_ptr<BarexManagedChannel> channel;
    BatchID progress_batch_id{0};
    std::function<void(BatchID)> notify_progress;
    std::atomic<uint32_t> pending_ops{0};
    std::atomic<uint32_t> failed_ops{0};
    std::atomic<size_t> transferred_bytes{0};
    std::atomic<TransferStatusEnum> status_word{TransferStatusEnum::INITIAL};

    void onOpDone(bool ok, size_t bytes,
                  const std::shared_ptr<BarexRuntimeCore>& core) {
        if (ok) {
            transferred_bytes.fetch_add(bytes, std::memory_order_relaxed);
        } else {
            failed_ops.fetch_add(1, std::memory_order_relaxed);
        }
        if (pending_ops.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            const TransferStatusEnum terminal =
                (failed_ops.load(std::memory_order_acquire) == 0)
                    ? TransferStatusEnum::COMPLETED
                    : TransferStatusEnum::FAILED;
            status_word.store(terminal, std::memory_order_release);
            if (core) {
                std::lock_guard<std::mutex> lk(core->notify_mu);
                if (!core->notify_disabled && notify_progress) {
                    notify_progress(progress_batch_id);
                }
            }
        }
    }
};

struct BarexSubBatch : public Transport::SubBatch {
    std::vector<std::shared_ptr<BarexTask>> task_list;
    size_t max_size = 0;
    size_t size() const override { return task_list.size(); }
};

// Next-gen TENT transport for Alibaba ACCL-Barex / SolarRDMA (e.g., PPU-ZW810E
// + vsolar_0). Enforces 64 MiB VRAM MR chunking, fail-closed CUDA VMM /
// expandable_segments detection, exact (addr, length) registration identity,
// atomic MR pinning during lookup, shared_ptr<BarexRuntimeCore> callback safety
// (zero raw `this` captures), TENT MemoryOptions permission semantics, per-NIC
// MR key binding, inbound-before-MR quiesce teardown, and multi-chunk RDMA
// WriteBatch/ReadBatch splitting with all-or-nothing submission.
class BarexTransport : public Transport {
   public:
    BarexTransport();
    ~BarexTransport() override;

    Status install(std::string& local_segment_name,
                   std::shared_ptr<ControlService> metadata,
                   std::shared_ptr<Topology> local_topology,
                   std::shared_ptr<Config> conf = nullptr) override;

    Status uninstall() override;

    Status quiesce() override;

    Status allocateSubBatch(SubBatchRef& batch, size_t max_size) override;

    Status freeSubBatch(SubBatchRef& batch) override;

    Status submitTransferTasks(
        SubBatchRef batch, const std::vector<Request>& request_list) override;

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override;

    Status addMemoryBuffer(BufferDesc& desc,
                           const MemoryOptions& options) override;

    Status addMemoryBuffer(std::vector<BufferDesc>& desc_list,
                           const MemoryOptions& options) override;

    Status removeMemoryBuffer(BufferDesc& desc) override;

    bool tracksLocalBuffer(const BufferDesc& desc) const override;

    bool hasQuarantinedBuffer(const BufferDesc& desc) const override;

    Status removeQuarantinedBuffer(const BufferDesc& desc) override;

    const char* getName() const override { return "barex"; }

    double getEstimatedBandwidth() const override { return 75.0e9; }

    bool supportsParallelBatchSubmit() const override { return true; }

   private:
    struct PeerBufferEntry {
        uint64_t addr = 0;
        uint64_t length = 0;
        BarexBufferAttr attr;
    };

    struct PeerEntry {
        SegmentDescRef snapshot;
        BarexPeerAttr attr;
        std::vector<std::shared_ptr<BarexManagedChannel>> channels;
        std::atomic<uint64_t> rr_cursor{0};
        std::map<BarexBufferKey, std::shared_ptr<PeerBufferEntry>> buffers;
    };

    struct ResolvedTarget {
        std::shared_ptr<PeerEntry> peer;
        std::shared_ptr<PeerBufferEntry> buffer;
    };

    struct BufferPin {
        std::shared_ptr<BarexRuntimeCore> core;
        std::shared_ptr<BarexLocalBuffer> buf;

        BufferPin() = default;
        BufferPin(std::shared_ptr<BarexRuntimeCore> c,
                  std::shared_ptr<BarexLocalBuffer> b)
            : core(std::move(c)), buf(std::move(b)) {}
        BufferPin(BufferPin&& other) noexcept
            : core(std::move(other.core)), buf(std::move(other.buf)) {}
        BufferPin& operator=(BufferPin&& other) noexcept {
            if (this != &other) {
                release();
                core = std::move(other.core);
                buf = std::move(other.buf);
            }
            return *this;
        }
        BufferPin(const BufferPin&) = delete;
        BufferPin& operator=(const BufferPin&) = delete;
        ~BufferPin() { release(); }

        void release() {
            if (buf && core) {
                auto b = std::move(buf);
                auto c = std::move(core);
                c->releaseBufferPin(b);
            }
            core.reset();
        }

        std::shared_ptr<BarexLocalBuffer> handoff() {
            core.reset();
            return std::move(buf);
        }
    };

    Status openBarexResources();
    void stopInboundServerPath();
    void closeAllPeerChannels();
    void closeManagedChannel(
        const std::shared_ptr<BarexManagedChannel>& barex_ch);
    void closeBarexResources();
    Status publishPeerAttr();
    Status unpublishPeerAttr();
    Status ensurePeerChannels(
        PeerEntry& peer,
        std::vector<std::shared_ptr<BarexManagedChannel>>& replaced_channels);
    Status resolveTarget(const Request& request, ResolvedTarget& target);
    bool rangesOverlapLocked(uint64_t addr, uint64_t length) const;
    bool pinLocalBuffer(uint64_t addr, uint64_t length, BufferPin& out_pin);
    std::string resolveBindAddress() const;

   private:
    bool installed_ = false;
    std::mutex lifecycle_mutex_;

    std::string local_segment_name_;
    std::shared_ptr<ControlService> metadata_;
    std::shared_ptr<Topology> local_topology_;
    BarexParams params_;
    std::string advertised_ip_;
    int listen_port_ = 0;

    std::vector<accl::barex::XDevice*> devices_;
    accl::barex::XThreadpool* server_threadpool_ = nullptr;
    std::vector<accl::barex::XContext*> server_contexts_;
    accl::barex::XListener* listener_ = nullptr;

    std::shared_ptr<BarexRuntimeCore> core_;

    std::mutex peers_mutex_;
    std::unordered_map<SegmentID, std::shared_ptr<PeerEntry>> peers_;
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_BAREX_TRANSPORT_H_
