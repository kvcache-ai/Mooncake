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

#ifndef BAREX_COMPLETION_H_
#define BAREX_COMPLETION_H_

#include <cstdint>

#include "transport/transport.h"

// Completion accounting shared by the BarexTransport submit path and its
// status query. Keeping the rules here (rather than inside the lambdas of
// submitTransferTask) lets the real Transport::Slice / TransferTask /
// BatchDesc state machine be unit tested without a NIC or the accl_barex SDK.
namespace mooncake {
namespace barex {

// A task settles only when its submission is sealed and every counted unit
// has reported, so a charged unit has to move both slice_count and the
// failed count; otherwise a request that stopped short would summarise as
// COMPLETED with fewer bytes than requested.
inline void chargeFailedUnit(Transport::TransferTask *task) {
    __atomic_add_fetch(&task->slice_count, 1, __ATOMIC_ACQ_REL);
    __atomic_add_fetch(&task->failed_slice_count, 1, __ATOMIC_ACQ_REL);
    __atomic_add_fetch(&task->completion_state, 1, __ATOMIC_ACQ_REL);
}

inline void markBatchFailed(Transport::TransferTask *task) {
    if (task->batch_id) {
        Transport::toBatchDesc(task->batch_id)
            .has_failure.store(true, std::memory_order_release);
    }
}

// Planning was abandoned after the submit watermark had already posted a
// prefix of this task. The posted slices complete normally, so without an
// extra failed unit the seal would publish COMPLETED even though the tail was
// never transferred. Charge one failed unit for the abandoned tail. Tasks
// with no queued slices are left to chargeUnplannedTask().
inline bool chargeAbandonedTail(Transport::TransferTask *task) {
    if (__atomic_load_n(&task->slice_count, __ATOMIC_ACQUIRE) == 0)
        return false;
    markBatchFailed(task);
    chargeFailedUnit(task);
    return true;
}

// Planning failed before the task queued anything. Without a unit of its own
// the seal would publish 0 of 0 slices as COMPLETED.
inline bool chargeUnplannedTask(Transport::TransferTask *task) {
    if (__atomic_load_n(&task->slice_count, __ATOMIC_ACQUIRE) != 0)
        return false;
    markBatchFailed(task);
    chargeFailedUnit(task);
    return true;
}

// Status mapping for getTransferStatus. `sealed` mirrors
// Slice::kCompletionSealBit; counting is only final once submission is
// sealed, because slices are posted while slice_count is still growing.
inline Transport::TransferStatusEnum evaluateTaskCompletion(
    uint64_t slice_count, uint64_t success_slice_count,
    uint64_t failed_slice_count, bool sealed) {
    if (!sealed || success_slice_count + failed_slice_count != slice_count)
        return Transport::TransferStatusEnum::WAITING;
    return failed_slice_count ? Transport::TransferStatusEnum::FAILED
                              : Transport::TransferStatusEnum::COMPLETED;
}

}  // namespace barex
}  // namespace mooncake

#endif  // BAREX_COMPLETION_H_
