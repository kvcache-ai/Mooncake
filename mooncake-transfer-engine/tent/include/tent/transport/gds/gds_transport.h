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

#ifndef GDS_TRANSPORT_H_
#define GDS_TRANSPORT_H_

#include <bits/stdint-uintn.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <cufile.h>

#include "tent/runtime/control_plane.h"
#include "tent/runtime/transport.h"

namespace mooncake {
namespace tent {

class GdsFileContext;
class GdsTransportTestPeer;

struct IOParamRange {
    size_t base = 0;
    size_t count = 0;
    size_t transferred_bytes = 0;
    TransferStatusEnum status = TransferStatusEnum::PENDING;
    // Public status stays PENDING until every slice in this range is
    // physically terminal. Preserve the first observed failure while sibling
    // slices drain so cancellation cannot mask the original result.
    TransferStatusEnum known_failure = TransferStatusEnum::PENDING;
};

// Wrapper for reusable CUfileBatchHandle_t
// cuFileBatchIOSetUp is expensive, so we reuse handles
struct BatchHandle {
    CUfileBatchHandle_t handle;
    int max_nr;  // max number of batch entries
};

struct GdsSubBatch : public Transport::SubBatch {
    size_t max_size;
    BatchHandle* batch_handle;  // Pointer to reusable handle from pool
    std::vector<IOParamRange> io_param_ranges;
    std::vector<CUfileIOParams_t> io_params;
    std::vector<std::shared_ptr<GdsFileContext>> file_contexts;
    // Scratch buffer populated by cuFileBatchIOGetStatus().
    std::vector<CUfileIOEvents_t> io_events;
    // Stable per-slice status cache indexed by the cookie carried in each IO.
    std::vector<CUfileIOEvents_t> cached_events;
    bool poll_failed = false;
    bool cancel_requested = false;
    bool submit_uncertain = false;
    std::chrono::steady_clock::time_point next_warning{};
    std::mutex status_mutex;
    virtual size_t size() const { return io_param_ranges.size(); }
};

class GdsTransport : public Transport {
   public:
    GdsTransport();

    ~GdsTransport();

    virtual Status install(std::string& local_segment_name,
                           std::shared_ptr<ControlService> metadata,
                           std::shared_ptr<Topology> local_topology,
                           std::shared_ptr<Config> conf = nullptr);

    virtual Status uninstall();

    Status quiesce() override;

    virtual Status allocateSubBatch(SubBatchRef& batch, size_t max_size);

    virtual Status freeSubBatch(SubBatchRef& batch);

    virtual Status submitTransferTasks(
        SubBatchRef batch, const std::vector<Request>& request_list);

    virtual Status getTransferStatus(SubBatchRef batch, int task_id,
                                     TransferStatus& status);

    virtual Status addMemoryBuffer(BufferDesc& desc,
                                   const MemoryOptions& options);

    virtual Status removeMemoryBuffer(BufferDesc& desc);

    bool tracksLocalBuffer(const BufferDesc& desc) const override;

    virtual const char* getName() const { return "gds"; }

   private:
    friend class GdsTransportTestPeer;

    static TransferStatus aggregateTransferStatus(
        const std::vector<CUfileIOEvents_t>& events, size_t base, size_t count,
        bool& all_terminal);

    Status updateBatchStatus(GdsSubBatch* batch);

    Status cancelBatch(GdsSubBatch* batch);

    static bool allBatchIOsTerminal(const GdsSubBatch* batch);

    static bool canPoolHandle(const GdsSubBatch* batch);

    static bool isTerminalFailure(TransferStatusEnum status);

    static void destroySubBatch(GdsSubBatch* batch);

    void drainBatch(GdsSubBatch* batch);

    void requestCancel(GdsSubBatch* batch);

    std::string getGdsFilePath(SegmentID handle);

    std::shared_ptr<GdsFileContext> getOrCreateFileContext(
        SegmentID target_id, const std::string& path);

    std::shared_ptr<GdsFileContext> findFileContext(SegmentID target_id);

    Status findRegisteredBuffer(void* source, size_t length,
                                void*& registered_base,
                                size_t& registered_offset);

   private:
    // Submissions hold a shared lock through validation and SDK dispatch.
    // Teardown and deregistration take exclusive ownership and poll cuFile
    // directly, independent of the engine progress worker.
    mutable std::shared_mutex lifecycle_mutex_;
    std::atomic<bool> quiescing_{false};
    bool installed_;
    std::string local_segment_name_;
    std::shared_ptr<Topology> local_topology_;
    std::shared_ptr<ControlService> metadata_;
    std::shared_ptr<Config> conf_;

    RWSpinlock file_context_lock_;
    using FileContextMap =
        std::unordered_map<SegmentID, std::shared_ptr<GdsFileContext>>;
    FileContextMap file_context_map_;

    std::map<uint64_t, uint64_t> registered_buffers_;

    // Object pool for BatchHandle to avoid frequent cuFileBatchIOSetUp/Destroy
    // CUfileBatchHandle_t is reusable per cuFile API documentation
    std::vector<BatchHandle*> handle_pool_;

    // Track all allocated sub-batches to clean up on uninstall
    std::vector<GdsSubBatch*> allocated_batches_;
};
}  // namespace tent
}  // namespace mooncake

#endif  // GDS_TRANSPORT_H_
