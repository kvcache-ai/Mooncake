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

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <nanobind/nanobind.h>
#include <sys/time.h>

#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <memory>
#include <shared_mutex>
#include <stack>
#include <string>
#include <vector>

#include "common/base/status.h"
#include "transfer_engine.h"
#ifdef USE_INTRA_NVLINK
#include "transport/intranode_nvlink_transport/intranode_nvlink_transport.h"
#endif
#include "transfer_engine_c.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/transport.h"

namespace py = nanobind;

using namespace mooncake;

class ScatterTransferTicket;

const static size_t kDefaultBufferCapacity = 2ull * 1024 * 1024 * 1024;
const static size_t kSlabSizeKBTabLen = 16;
const static size_t kMaxClassId = kSlabSizeKBTabLen - 1;
const static size_t kSlabSizeKB[] = {
    8,         16,        32,         64,        128,      256,
    512,       1024,      2 * 1024,   4 * 1024,  8 * 1024, 16 * 1024,
    32 * 1024, 64 * 1024, 128 * 1024, 256 * 1024};

class TransferEnginePy {
   public:
    enum class TransferOpcode { READ = 0, WRITE = 1 };
    struct TransferNotify {
        std::string name;
        std::string msg;
    };

   public:
    using BatchDesc = Transport::BatchDesc;

   public:
    TransferEnginePy();

    ~TransferEnginePy();

    int initialize(const char *local_hostname, const char *metadata_server,
                   const char *protocol, const char *device_name);

    int initializeExt(const char *local_hostname, const char *metadata_server,
                      const char *protocol, const char *device_name,
                      const char *metadata_type);

    int getRpcPort();

    uintptr_t allocateManagedBuffer(size_t length);

    int freeManagedBuffer(uintptr_t user_tensor, size_t length);

    int transferSyncWrite(const char *target_hostname, uintptr_t buffer,
                          uintptr_t peer_buffer_address, size_t length,
                          const std::string &transport_hint = "",
                          const std::string &nic_hint = "");

    batch_id_t transferSubmitWrite(const char *target_hostname,
                                   uintptr_t buffer,
                                   uintptr_t peer_buffer_address, size_t length,
                                   const std::string &transport_hint = "",
                                   const std::string &nic_hint = "");

    int transferCheckStatus(batch_id_t batch_id);

    std::vector<int> batchTransferCheckStatus(
        const std::vector<batch_id_t> &batch_ids);

    int transferSyncRead(const char *target_hostname, uintptr_t buffer,
                         uintptr_t peer_buffer_address, size_t length,
                         const std::string &transport_hint = "",
                         const std::string &nic_hint = "");

    int batchTransferSyncWrite(const char *target_hostname,
                               std::vector<uintptr_t> buffers,
                               std::vector<uintptr_t> peer_buffer_addresses,
                               std::vector<size_t> lengths,
                               const std::string &transport_hint = "",
                               const std::string &nic_hint = "");

    int batchTransferSyncRead(const char *target_hostname,
                              std::vector<uintptr_t> buffers,
                              std::vector<uintptr_t> peer_buffer_addresses,
                              std::vector<size_t> lengths,
                              const std::string &transport_hint = "",
                              const std::string &nic_hint = "");

    std::shared_ptr<ScatterTransferTicket> scatterTransferSyncWriteWithTicket(
        const std::string &endpoint,
        const std::vector<uintptr_t> &local_base_addresses,
        const std::vector<size_t> &local_capacities,
        const std::vector<uint64_t> &remote_base_addresses,
        const std::vector<size_t> &remote_capacities,
        const std::vector<std::vector<size_t>> &local_offsets,
        const std::vector<std::vector<size_t>> &remote_offsets,
        const std::vector<std::vector<size_t>> &lengths);

    std::shared_ptr<ScatterTransferTicket> scatterTransferSyncReadWithTicket(
        const std::string &endpoint,
        const std::vector<uintptr_t> &local_base_addresses,
        const std::vector<size_t> &local_capacities,
        const std::vector<uint64_t> &remote_base_addresses,
        const std::vector<size_t> &remote_capacities,
        const std::vector<std::vector<size_t>> &local_offsets,
        const std::vector<std::vector<size_t>> &remote_offsets,
        const std::vector<std::vector<size_t>> &lengths);

    batch_id_t batchTransferAsyncWrite(
        const char *target_hostname, const std::vector<uintptr_t> &buffers,
        const std::vector<uintptr_t> &peer_buffer_addresses,
        const std::vector<size_t> &lengths,
        const std::string &transport_hint = "",
        const std::string &nic_hint = "");

    batch_id_t batchTransferAsyncRead(
        const char *target_hostname, const std::vector<uintptr_t> &buffers,
        const std::vector<uintptr_t> &peer_buffer_addresses,
        const std::vector<size_t> &lengths,
        const std::string &transport_hint = "",
        const std::string &nic_hint = "");

    // Buffer-protocol variants of the batch APIs. Each argument is a
    // contiguous 1-D array of 8-byte integers (a NumPy uint64/int64 array,
    // an array.array('Q'), ...). Large batches skip building three Python
    // lists of ints and converting them one element at a time.
    int batchTransferSyncWriteArrays(const char *target_hostname,
                                     py::handle buffers,
                                     py::handle peer_buffer_addresses,
                                     py::handle lengths,
                                     const std::string &transport_hint = "",
                                     const std::string &nic_hint = "");

    int batchTransferSyncReadArrays(const char *target_hostname,
                                    py::handle buffers,
                                    py::handle peer_buffer_addresses,
                                    py::handle lengths,
                                    const std::string &transport_hint = "",
                                    const std::string &nic_hint = "");

    batch_id_t batchTransferAsyncWriteArrays(
        const char *target_hostname, py::handle buffers,
        py::handle peer_buffer_addresses, py::handle lengths,
        const std::string &transport_hint = "",
        const std::string &nic_hint = "");

    batch_id_t batchTransferAsyncReadArrays(
        const char *target_hostname, py::handle buffers,
        py::handle peer_buffer_addresses, py::handle lengths,
        const std::string &transport_hint = "",
        const std::string &nic_hint = "");

    // Page-gathered batch transfer: `fields` is a C-contiguous [F, 5] array
    // of 8-byte integers, one row (src_base, src_stride, dst_base,
    // dst_stride, length) per field; `src_pages` / `dst_pages` are 1-D
    // arrays of P page ids. Descriptor (f, i) copies `length` bytes from
    // src_base + src_pages[i] * src_stride to dst_base + dst_pages[i] *
    // dst_stride. The F x P descriptors are expanded here, field-major, and
    // submitted in batches of at most `max_batch_size` (0: one batch).
    // Returns 0, or the first batch's nonzero status.
    int batchTransferSyncWritePages(const char *target_hostname,
                                    py::handle src_pages, py::handle dst_pages,
                                    py::handle fields,
                                    size_t max_batch_size = 0,
                                    const std::string &transport_hint = "",
                                    const std::string &nic_hint = "");

    int batchTransferSyncReadPages(const char *target_hostname,
                                   py::handle src_pages, py::handle dst_pages,
                                   py::handle fields, size_t max_batch_size = 0,
                                   const std::string &transport_hint = "",
                                   const std::string &nic_hint = "");

    int batchTransferSyncPages(const char *target_hostname,
                               py::handle src_pages, py::handle dst_pages,
                               py::handle fields, size_t max_batch_size,
                               TransferOpcode opcode,
                               const std::string &transport_hint,
                               const std::string &nic_hint);

    int transferSync(const char *target_hostname, uintptr_t buffer,
                     uintptr_t peer_buffer_address, size_t length,
                     TransferOpcode opcode, TransferNotify *notify = nullptr,
                     const std::string &transport_hint = "",
                     const std::string &nic_hint = "");

    // Known issue: in a few inference engines and benchmarks, accuracy
    // may be affected when using the batchTransferSync API. We currently
    // found this issue only in multi-node NVLink transfers.
    int batchTransferSync(const char *target_hostname,
                          std::vector<uintptr_t> buffers,
                          std::vector<uintptr_t> peer_buffer_addresses,
                          std::vector<size_t> lengths, TransferOpcode opcode,
                          TransferNotify *notify = nullptr,
                          const std::string &transport_hint = "",
                          const std::string &nic_hint = "");

    using PreparedBatch = TransferEngine::PreparedBatch;
    std::optional<PreparedBatch> prepareBatch(
        const char *target_hostname, const std::vector<uintptr_t> &buffers,
        const std::vector<uintptr_t> &peer_buffer_addresses,
        const std::vector<size_t> &lengths, TransferOpcode opcode,
        const std::string &transport_hint, const std::string &nic_hint);

    batch_id_t batchTransferAsync(
        const char *target_hostname, const std::vector<uintptr_t> &buffers,
        const std::vector<uintptr_t> &peer_buffer_addresses,
        const std::vector<size_t> &lengths, TransferOpcode opcode,
        const std::string &transport_hint = "",
        const std::string &nic_hint = "",
        bool enable_completion_notification = false);

    int getBatchTransferStatus(const std::vector<batch_id_t> &batch_ids);

#ifdef USE_CUDA
    void batchTransferOnCuda(
        const char *target_hostname, const std::vector<uintptr_t> &buffers,
        const std::vector<uintptr_t> &peer_buffer_addresses,
        const std::vector<size_t> &lengths, TransferOpcode opcode,
        uintptr_t stream_ptr = 0, const std::string &transport_hint = "",
        const std::string &nic_hint = "");

    void transferWriteOnCuda(const char *target_hostname, uintptr_t buffer,
                             uintptr_t peer_buffer_address, size_t length,
                             uintptr_t stream_ptr = 0,
                             const std::string &transport_hint = "",
                             const std::string &nic_hint = "");

    void transferReadOnCuda(const char *target_hostname, uintptr_t buffer,
                            uintptr_t peer_buffer_address, size_t length,
                            uintptr_t stream_ptr = 0,
                            const std::string &transport_hint = "",
                            const std::string &nic_hint = "");

    void batchTransferWriteOnCuda(
        const char *target_hostname, const std::vector<uintptr_t> &buffers,
        const std::vector<uintptr_t> &peer_buffer_addresses,
        const std::vector<size_t> &lengths, uintptr_t stream_ptr = 0,
        const std::string &transport_hint = "",
        const std::string &nic_hint = "");

    void batchTransferReadOnCuda(
        const char *target_hostname, const std::vector<uintptr_t> &buffers,
        const std::vector<uintptr_t> &peer_buffer_addresses,
        const std::vector<size_t> &lengths, uintptr_t stream_ptr = 0,
        const std::string &transport_hint = "",
        const std::string &nic_hint = "");
#endif

    uintptr_t getFirstBufferAddress(const std::string &segment_name);

    // Pre-connect every (local_ctx, peer_nic) pair for `segment_name` so the
    // first submitTransfer does not stall on handshake RPC + fi_av_insert.
    // No-op on non-EFA builds or when the EFA transport is not installed.
    int warmupEfaSegment(const std::string &segment_name);

    int writeBytesToBuffer(uintptr_t dest_address, const char *src_ptr,
                           size_t length) {
        memcpy((void *)dest_address, (void *)src_ptr, length);
        return 0;
    }

    py::bytes readBytesFromBuffer(uintptr_t source_address, size_t length) {
        return py::bytes(
            static_cast<const char *>(reinterpret_cast<void *>(source_address)),
            length);
    }

    int enableMemoryRegistrationReuse();

    // FOR EXPERIMENT ONLY
    int registerMemory(uintptr_t buffer_addr, size_t capacity,
                       const std::string &location = kWildcardLocation,
                       bool remote_accessible = true);

    // must be called before TransferEnginePy::~TransferEnginePy()
    int unregisterMemory(uintptr_t buffer_addr);

    int disconnectAllPeers();

    int batchRegisterMemory(std::vector<uintptr_t> buffer_addresses,
                            std::vector<size_t> capacities,
                            const std::string &location = kWildcardLocation);

    int batchUnregisterMemory(std::vector<uintptr_t> buffer_addresses);

    std::string getLocalTopology(const char *device_name);

    std::vector<TransferNotify> getNotifies();

    int sendProbe(const std::string &peer_server_name);

    int refreshSession(const std::string &peer_server_name);

    std::shared_ptr<TransferEngine> getEngine() const { return engine_; }

    // Experimental: the caller must globally fence transfers and exclude all
    // concurrent submissions and memory registration changes. This mutex does
    // not establish engine-wide quiescence. Failure can leave a partial reset.
    int resetReshardPeersQuiescent(const std::vector<std::string> &peers) {
#ifdef USE_INTRA_NVLINK
        std::lock_guard<std::mutex> guard(mutex_);
        auto *transport = dynamic_cast<mooncake::IntraNodeNvlinkTransport *>(
            engine_->getTransport("nvlink_intra"));
        if (!transport) return -1;
        auto metadata = engine_->getMetadata();
        for (const auto &peer : peers) {
            auto peer_id = metadata->getCachedSegmentID(peer);
            if (peer_id == LOCAL_SEGMENT_ID) return -1;
            if (peer_id != static_cast<uint64_t>(-1) &&
                transport->resetPeerMappingsQuiescent(peer_id) != 0)
                return -1;
            if (metadata->invalidateRemoteSegmentCache(peer) != 0) return -1;
            handle_map_.erase(peer);
        }
        return 0;
#else
        return -1;
#endif
    }

    uintptr_t getEnginePtr() const { return (uintptr_t)engine_.get(); }

   private:
    std::optional<std::vector<TransferRequest>> buildBatchRequests(
        const char *target_hostname, const std::vector<uintptr_t> &buffers,
        const std::vector<uintptr_t> &peer_buffer_addresses,
        const std::vector<size_t> &lengths, TransferOpcode opcode,
        const std::string &transport_hint, const std::string &nic_hint);
    void evictStaleSegment(const std::string &target_hostname,
                           Transport::SegmentHandle failed_handle);

    std::shared_ptr<ScatterTransferTicket> scatterTransferSyncWithTicket(
        const std::string &endpoint,
        const std::vector<uintptr_t> &local_base_addresses,
        const std::vector<size_t> &local_capacities,
        const std::vector<uint64_t> &remote_base_addresses,
        const std::vector<size_t> &remote_capacities,
        const std::vector<std::vector<size_t>> &local_offsets,
        const std::vector<std::vector<size_t>> &remote_offsets,
        const std::vector<std::vector<size_t>> &lengths, TransferOpcode opcode);

    int resolveNicHint(const std::string &name) const;

    int checkSingleBatchStatus(batch_id_t batch_id);

    char *allocateRawBuffer(size_t capacity);

    int findClassId(size_t size);

    int doBuddyAllocate(int class_id);

   private:
    // Held across preparation (which releases the GIL) and engine replacement.
    std::shared_mutex prepare_mutex_;
    std::shared_ptr<TransferEngine> engine_;
    Transport *xport_;

    std::mutex mutex_;
    std::vector<std::stack<char *>> free_list_;
    std::vector<char *> buffer_list_;
    std::unordered_set<char *> large_buffer_list_;
    std::unordered_map<std::string, Transport::SegmentHandle> handle_map_;
    bool auto_discovery_;

    uint64_t transfer_timeout_nsec_;
};
