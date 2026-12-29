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

#include "transport/ascend_transport/ascend_direct_transport/sync_transfer_executor.h"

#include <glog/logging.h>

#include "common.h"
#include "transfer_metadata.h"

namespace mooncake {
namespace {
constexpr int32_t kDefaultDisconnectTime = 1000;
}  // namespace

SyncTransferExecutor::SyncTransferExecutor(const InitParams& params)
    : TransferExecutorBase(params) {}

SyncTransferExecutor::~SyncTransferExecutor() {
    SyncTransferExecutor::finalize();
}

int SyncTransferExecutor::initialize() { return initEngines(); }

void SyncTransferExecutor::finalize() {
    // Same lock disconnectAllPeers() holds, so teardown cannot free engines
    // while that call is still using them.
    std::lock_guard<std::mutex> disconnect_all(disconnect_all_mutex_);
    if (finalized_) {
        return;
    }
    cleanupConnections();
    finalizeEngines();
    finalized_ = true;
}

TransferExecutorBase::ExecuteResult SyncTransferExecutor::execute(
    size_t local_engine_idx, const std::string& target_adxl_engine_name,
    hixl::TransferOp operation, std::vector<Transport::Slice*>& slice_list,
    const std::shared_ptr<TransferMetadata::SegmentDesc>& target_segment_desc) {
    if (local_engine_idx >= adxl_engines_.size()) {
        LOG(ERROR) << "Invalid local_engine_idx: " << local_engine_idx;
        return {.ret = -1, .status = hixl::FAILED, .retryable = false};
    }

    auto* engine = adxl_engines_[local_engine_idx].get();
    if (!params_.auto_connect) {
        int ret = checkAndConnect(local_engine_idx, target_adxl_engine_name);
        if (ret != 0) {
            return {.ret = -1, .status = hixl::FAILED, .retryable = true};
        }
    }

    auto op_descs = buildMergedOpDescs(slice_list, target_segment_desc);

    auto status =
        engine->TransferSync(target_adxl_engine_name.c_str(), operation,
                             op_descs, params_.transfer_timeout);

    if (status != hixl::SUCCESS) {
        if (!params_.auto_connect) {
            disconnect(local_engine_idx, target_adxl_engine_name,
                       kDefaultDisconnectTime);
        }
        return {.ret = -1, .status = status, .retryable = true};
    }

    recordConnectedSegment(local_engine_idx, target_adxl_engine_name);

    if (params_.use_short_connection) {
        disconnect(local_engine_idx, target_adxl_engine_name,
                   params_.connect_timeout);
    }
    Transport::Slice::markSuccessBatch(slice_list);
    return {.ret = 0, .status = status, .retryable = false};
}

}  // namespace mooncake
