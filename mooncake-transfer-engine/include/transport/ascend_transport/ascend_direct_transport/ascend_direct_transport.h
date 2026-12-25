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

#ifndef ASCEND_DIRECT_TRANSPORT_H
#define ASCEND_DIRECT_TRANSPORT_H

#include <memory>
#include <string>
#include <vector>
#include <condition_variable>

#include "transfer_metadata.h"
#include "transport/transport.h"

#include "slice_dispatcher.h"
#include "transfer_executor_base.h"
#include <acl/acl.h>

namespace mooncake {
class TransferMetadata;

// Thread-local vector buffer pool for AscendDirectTransport
// TransferTask::slice_list. Reuses empty std::vector<Transport::Slice*> backing
// buffers across batches so single-slice tasks avoid per-task malloc/free
// without changing TransferTask layout in transport.h.
class AscendSlicePool {
   public:
    static constexpr size_t kMaxCapacity = 65536;
    static constexpr size_t kMaxCachedVecCapacity = 4;

    AscendSlicePool() = default;
    ~AscendSlicePool() = default;

    AscendSlicePool(const AscendSlicePool&) = delete;
    AscendSlicePool& operator=(const AscendSlicePool&) = delete;

    // Defined out-of-line in ascend_direct_transport.cpp so libtransfer_engine
    // (MultiTransport::tryFreeBatchID) and ascend_transport share one
    // thread-local instance across DSO boundaries.
    static AscendSlicePool& get();

    void acquireSliceList(std::vector<Transport::Slice*>& dst) noexcept {
        if (dst.capacity() == 0 && !free_slice_lists_.empty()) {
            dst = std::move(free_slice_lists_.back());
            free_slice_lists_.pop_back();
        }
    }

    void recycleSliceList(std::vector<Transport::Slice*>& src) noexcept {
        src.clear();
        const size_t cap = src.capacity();
        if (cap > 0 && cap <= kMaxCachedVecCapacity &&
            free_slice_lists_.size() < kMaxCapacity) {
            try {
                free_slice_lists_.push_back(std::move(src));
            } catch (...) {
                // OOM on pool vector growth: leave src to be freed normally.
            }
        }
    }

   private:
    std::vector<std::vector<Transport::Slice*>> free_slice_lists_;
};

class AscendDirectTransport : public Transport {
   public:
    using BufferDesc = TransferMetadata::BufferDesc;
    using SegmentDesc = TransferMetadata::SegmentDesc;

   public:
    AscendDirectTransport();

    ~AscendDirectTransport() override;

    // In agent mode, bound callers use their current engine. Context-less
    // callers resolve each local buffer from its registration.
    Status submitTransfer(BatchID batch_id,
                          const std::vector<TransferRequest>& entries) override;

    Status submitTransferTask(
        const std::vector<TransferTask*>& task_list) override;

    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus& status) override;

    int install(std::string& local_server_name,
                std::shared_ptr<TransferMetadata> meta,
                std::shared_ptr<Topology> topo) override;

    const char* getName() const override { return "ascend_direct"; }

    int disconnectAllPeers();

    int registerLocalMemory(void* addr, size_t length,
                            const std::string& location, bool remote_accessible,
                            bool update_metadata) override;

    int unregisterLocalMemory(void* addr, bool update_metadata) override;

    int registerLocalMemoryBatch(
        const std::vector<Transport::BufferEntry>& buffer_list,
        const std::string& location) override;

    int unregisterLocalMemoryBatch(
        const std::vector<void*>& addr_list) override;

   private:
    int allocateLocalSegmentID();
    int32_t resolveLocalEngine(const TransferRequest& request,
                               const SegmentDesc* local_desc,
                               bool use_range_index) const;

    // Add one engine to segment desc
    int addEngineToSegmentDesc(int32_t device_id, aclrtContext context,
                               const std::string& host_ip, SegmentDesc* desc);

    int32_t base_port_ = 20000;
    // Mirrors globalConfig().ascend_agent_mode. ascend_agent_mode is enabled
    // both by the dummy client (inference/GPU process) and by the standalone
    // real client (real_client_main). The dummy client never installs this
    // transport, so within AscendDirectTransport this flag effectively means
    // "I am the independently-launched real client". In this mode the local
    // segment enumerates every local NPU device via ContextManager (the real
    // client owns all devices) instead of using the single current-device
    // context.
    bool agent_mode_{false};
    bool pairwise_{false};
    bool dual_engine_{false};
    bool roce_mode_{false};
    // Whether this TE uses Ascend fabric memory (host mem for Store, e.g. RoCE
    // D2H/H2D). Captured once at install time from globalConfig() and gated on
    // ascend_store_te_init, so a non-Store (e.g. P2P/HCCS) TE never inherits a
    // Store TE's fabric setting that leaked into the process-global flag. All
    // transfer-time decisions read this member, not the global.
    bool use_fabric_mem_{false};
    // Resolved protocol_desc contains "hccs:device". Captured at install,
    // with use_fabric_mem_, so a later clear of ascend_store_te_init does
    // not change the protocol this TE was created under.
    bool hccs_device_protocol_{false};
    std::vector<aclrtContext> local_engine_contexts_;
    // Same order as local_engine_contexts_. ACL logic ids, not a second
    // aclrtGetDevice call at dispatcher start.
    std::vector<int32_t> local_engine_device_ids_;

    std::unique_ptr<TransferExecutorBase> transfer_executor_;
    std::unique_ptr<ISliceDispatcher> dispatcher_;
};

}  // namespace mooncake
#endif  // ASCEND_DIRECT_TRANSPORT_H
