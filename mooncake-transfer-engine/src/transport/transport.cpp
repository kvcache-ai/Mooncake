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

#include "transport/transport.h"

#include "transfer_engine_config.h"
#include "error.h"
#include "transfer_engine.h"

namespace mooncake {

std::shared_ptr<const TransferEngineConfig> Transport::engineConfig() const {
    if (engine_config_) return engine_config_;
    return std::make_shared<const TransferEngineConfig>(
        TransferEngineConfig::FromEnvironment());
}
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
void Transport::releaseCongestionPermit(Slice *slice) {
    adaptive_congestion_control::complete(
        slice->rdma_congestion_control_permit,
        adaptive_congestion_control::OutcomeClass::kDerivedFlush,
        adaptive_congestion_control::FailureScope::kOperation);
}
#endif

thread_local static Transport::ThreadLocalSliceCache tl_slice_cache;

Transport::ThreadLocalSliceCache &Transport::getSliceCache() {
    return tl_slice_cache;
}

Transport::BatchID Transport::allocateBatchID(size_t batch_size) {
    auto batch_desc = new BatchDesc();
    if (!batch_desc) return ERR_MEMORY;
    batch_desc->id = BatchID(batch_desc);
    batch_desc->batch_size = batch_size;
    batch_desc->task_list.reserve(batch_size);
    batch_desc->context = NULL;
#ifdef CONFIG_USE_BATCH_DESC_SET
    batch_desc_lock_.lock();
    batch_desc_set_[batch_desc->id] = batch_desc;
    batch_desc_lock_.unlock();
#endif
    return batch_desc->id;
}

Status Transport::freeBatchID(BatchID batch_id) {
    if (!isValidBatchID(batch_id)) {
        return Status::InvalidArgument("Invalid batch ID");
    }
    auto &batch_desc = *((BatchDesc *)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    for (size_t task_id = 0; task_id < task_count; task_id++) {
        if (!batch_desc.task_list[task_id].is_finished) {
            LOG(ERROR) << "BatchID cannot be freed until all tasks are done";
            return Status::BatchBusy(
                "BatchID cannot be freed until all tasks are done");
        }
    }
    // Terminal tasks may still have completion callbacks unwinding while
    // holding a pin on this BatchDesc; wait for the pin count to drain.
    if (batch_desc.active_completion_callbacks.load(
            std::memory_order_acquire) != 0) {
        return Status::BatchBusy(
            "BatchID cannot be freed until completion callbacks are quiescent");
    }
    delete &batch_desc;
#ifdef CONFIG_USE_BATCH_DESC_SET
    RWSpinlock::WriteGuard guard(batch_desc_lock_);
    batch_desc_set_.erase(batch_id);
#endif
    return Status::OK();
}

int Transport::install(std::string &local_server_name,
                       std::shared_ptr<TransferMetadata> meta,
                       std::shared_ptr<Topology> topo) {
    local_server_name_ = local_server_name;
    metadata_ = meta;
    return 0;
}
}  // namespace mooncake
