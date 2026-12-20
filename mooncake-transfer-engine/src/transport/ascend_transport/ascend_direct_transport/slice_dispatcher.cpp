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

#include "transport/ascend_transport/ascend_direct_transport/slice_dispatcher.h"
#include "transport/ascend_transport/ascend_direct_transport/transfer_executor_base.h"
#include "transport/ascend_transport/ascend_direct_transport/utils.h"

#include "common.h"
#include "config.h"

#include <glog/logging.h>

#include <cstdlib>
#include <cstring>
#include <map>
#include <sstream>
#include <tuple>
#include <utility>

#include <acl/acl.h>

namespace mooncake {
namespace {
constexpr size_t kDefaultThreadPoolSize = 16U;
constexpr size_t kBufferModeThreadPoolSize = 1U;
constexpr size_t kMaxThreadPoolSize = 32U;
constexpr size_t kMemcpyThreadPoolSize = 6U;

void StartMemcpyThreadPool(TransferExecutorBase* executor,
                           std::unique_ptr<AscendThreadPool>& pool,
                           const std::vector<int>& affinity_cpus) {
    pool = std::make_unique<AscendThreadPool>(kMemcpyThreadPoolSize, "mc-cpy-",
                                              affinity_cpus);
    auto* raw = pool.get();
    executor->setLocalCopyTaskRunner(
        [raw](std::function<void()> task) { raw->enqueue(std::move(task)); });
}

void StopMemcpyThreadPool(TransferExecutorBase* executor,
                          std::unique_ptr<AscendThreadPool>& pool) {
    if (executor != nullptr) {
        executor->setLocalCopyTaskRunner(nullptr);
    }
    if (pool) {
        pool->stop();
    }
}

// Runs one slice group on a dispatcher worker: binds the ACL context of the
// local engine and hands the list to the executor. Enqueue already split the
// list by target engine, so the worker runs it directly.
void RunSliceGroup(TransferExecutorBase* executor,
                   const std::vector<aclrtContext>& contexts,
                   const std::vector<Transport::Slice*>& slices) {
    size_t engine_idx = 0;
    if (!slices.empty() && slices[0]->ascend_direct.engine_id >= 0) {
        engine_idx = static_cast<size_t>(slices[0]->ascend_direct.engine_id);
    }
    if (engine_idx < contexts.size()) {
        auto ret = aclrtSetCurrentContext(contexts[engine_idx]);
        if (ret != ACL_ERROR_NONE) {
            LOG(ERROR) << "DefaultSliceDispatcher: aclrtSetCurrentContext "
                          "failed, engine_idx: "
                       << engine_idx << ", errmsg: " << aclGetRecentErrMsg();
            for (auto* s : slices) {
                s->markFailed();
            }
            return;
        }
    }
    executor->processGroupedSliceList(slices);
}

std::string CpuRangeText(const std::vector<int>& cpus) {
    std::ostringstream out;
    size_t i = 0;
    while (i < cpus.size()) {
        size_t j = i;
        while (j + 1 < cpus.size() && cpus[j + 1] == cpus[j] + 1) {
            ++j;
        }
        if (i != 0) {
            out << ',';
        }
        if (j == i) {
            out << cpus[i];
        } else {
            out << cpus[i] << '-' << cpus[j];
        }
        i = j + 1;
    }
    return out.str();
}
}  // namespace

size_t DefaultSliceDispatcher::resolveThreadPoolSize() const {
    if (transfer_executor_->getUseBufferPool()) {
        return kBufferModeThreadPoolSize;
    }
    const char* ascend_thread_pool_size_str = getEnvWithFallback(
        "MC_ASCEND_THREAD_POOL_SIZE", "ASCEND_THREAD_POOL_SIZE");
    if (ascend_thread_pool_size_str) {
        auto opt = parseFromString<int32_t>(ascend_thread_pool_size_str);
        if (opt.has_value()) {
            if (opt.value() > 0 &&
                static_cast<size_t>(opt.value()) <= kMaxThreadPoolSize) {
                auto size = static_cast<size_t>(opt.value());
                LOG(INFO) << "Set thread pool size to:" << size;
                return size;
            }
            LOG(WARNING) << "Invalid thread pool size:" << opt.value();
        }
    }
    return kDefaultThreadPoolSize;
}

DefaultSliceDispatcher::DefaultSliceDispatcher(
    TransferExecutorBase* transfer_executor,
    const std::vector<aclrtContext>& local_engine_contexts,
    const std::vector<int32_t>& logic_device_ids)
    : transfer_executor_(transfer_executor),
      local_engine_contexts_(local_engine_contexts) {
    const AscendAffinityPlan affinity =
        BuildAscendAffinityPlan(logic_device_ids);
    if (logic_device_ids.size() <= 1) {
        thread_pool_ = std::make_unique<AscendThreadPool>(
            resolveThreadPoolSize(), "ascend-wk-", affinity.shared_cpus);
        StartMemcpyThreadPool(transfer_executor_, memcpy_thread_pool_,
                              affinity.shared_cpus);
        if (!affinity.shared_cpus.empty()) {
            AllocationAffinityPools pools;
            pools.shared = MakeAllocationRunner(thread_pool_.get());
            PublishAllocationAffinityPools(thread_pool_.get(),
                                           std::move(pools));
        }
        return;
    }

    const size_t device_count = logic_device_ids.size();
    const size_t transfer_threads = resolveThreadPoolSize();
    device_thread_pools_.reserve(device_count);
    device_memcpy_pools_.reserve(device_count);
    std::vector<AscendThreadPool*> memcpy_pools;
    memcpy_pools.reserve(device_count);
    std::vector<std::function<void(std::function<void()>)>> alloc_runners;
    alloc_runners.reserve(device_count);
    for (size_t i = 0; i < device_count; ++i) {
        std::vector<int> cpus;
        if (i < affinity.per_device_cpus.size()) {
            cpus = affinity.per_device_cpus[i];
        }
        const std::string index = std::to_string(i);
        device_thread_pools_.push_back(std::make_unique<AscendThreadPool>(
            transfer_threads, "aw" + index + "-", cpus));
        device_memcpy_pools_.push_back(std::make_unique<AscendThreadPool>(
            kMemcpyThreadPoolSize, "ac" + index + "-", cpus));
        memcpy_pools.push_back(device_memcpy_pools_.back().get());
        alloc_runners.push_back(
            MakeAllocationRunner(device_thread_pools_.back().get()));
        if (cpus.empty()) {
            LOG(INFO) << "[affinity] device " << logic_device_ids[i]
                      << " pools unbound";
        } else {
            LOG(INFO) << "[affinity] device " << logic_device_ids[i]
                      << " cpus=" << CpuRangeText(cpus);
        }
    }
    transfer_executor_->setLocalCopyTaskRunner([memcpy_pools](
                                                   std::function<void()> task) {
        int32_t device_id = -1;
        if (aclrtGetDevice(&device_id) != ACL_ERROR_NONE || device_id < 0 ||
            static_cast<size_t>(device_id) >= memcpy_pools.size() ||
            memcpy_pools[static_cast<size_t>(device_id)] == nullptr) {
            task();
            return;
        }
        memcpy_pools[static_cast<size_t>(device_id)]->enqueue(std::move(task));
    });
    AllocationAffinityPools pools;
    pools.per_device = std::move(alloc_runners);
    PublishAllocationAffinityPools(this, std::move(pools));
}

void DefaultSliceDispatcher::enqueue(
    std::vector<Transport::Slice*> slice_list) {
    if (!device_thread_pools_.empty()) {
        enqueuePerDevice(std::move(slice_list));
        return;
    }
    enqueueShared(std::move(slice_list));
}

void DefaultSliceDispatcher::enqueueShared(
    std::vector<Transport::Slice*> slice_list) {
    using GroupKey =
        std::pair<Transport::SegmentID, Transport::TransferRequest::OpCode>;
    std::map<GroupKey, std::vector<Transport::Slice*>> seg_to_slices;
    GroupKey last_key{};
    std::vector<Transport::Slice*>* last_vec = nullptr;
    for (auto slice : slice_list) {
        const GroupKey key{slice->target_id, slice->opcode};
        if (last_vec != nullptr && key == last_key) {
            last_vec->push_back(slice);
        } else {
            auto& vec = seg_to_slices[key];
            if (vec.empty() && seg_to_slices.size() == 1) {
                vec.reserve(slice_list.size());
            }
            vec.push_back(slice);
            last_key = key;
            last_vec = &vec;
        }
    }
    auto* executor = transfer_executor_;
    auto contexts = local_engine_contexts_;
    auto* pool = thread_pool_.get();
    for (auto& [key, slices] : seg_to_slices) {
        for (auto& group : executor->splitByTargetEngine(slices)) {
            pool->enqueue(
                [executor, contexts, moved_slices = std::move(group)] {
                    RunSliceGroup(executor, contexts, moved_slices);
                });
        }
    }
}

void DefaultSliceDispatcher::enqueuePerDevice(
    std::vector<Transport::Slice*> slice_list) {
    using GroupKey = std::tuple<size_t, Transport::SegmentID,
                                Transport::TransferRequest::OpCode>;
    std::map<GroupKey, std::vector<Transport::Slice*>> grouped;
    GroupKey last_key{};
    std::vector<Transport::Slice*>* last_vec = nullptr;
    for (auto* slice : slice_list) {
        const int32_t dev_id = slice->ascend_direct.engine_id;
        if (dev_id < 0 ||
            static_cast<size_t>(dev_id) >= device_thread_pools_.size()) {
            LOG(ERROR) << "DefaultSliceDispatcher: invalid engine_id "
                       << dev_id;
            slice->markFailed();
            continue;
        }
        const GroupKey key{static_cast<size_t>(dev_id), slice->target_id,
                           slice->opcode};
        if (last_vec != nullptr && key == last_key) {
            last_vec->push_back(slice);
        } else {
            auto& vec = grouped[key];
            if (vec.empty() && grouped.size() == 1) {
                vec.reserve(slice_list.size());
            }
            vec.push_back(slice);
            last_key = key;
            last_vec = &vec;
        }
    }
    auto* executor = transfer_executor_;
    auto contexts = local_engine_contexts_;
    for (auto& [key, slices] : grouped) {
        const size_t engine_idx = std::get<0>(key);
        for (auto& group : executor->splitByTargetEngine(slices)) {
            device_thread_pools_[engine_idx]->enqueue(
                [executor, contexts, engine_idx,
                 moved_slices = std::move(group)] {
                    RunSliceGroup(executor, contexts, moved_slices);
                });
        }
    }
}

void DefaultSliceDispatcher::stop() {
    // Dispatcher workers may be inside a copy that waits for memcpy helpers.
    // Join them before stopping the memcpy pools.
    if (!device_thread_pools_.empty()) {
        ClearAllocationAffinityPools(this);
        for (auto& pool : device_thread_pools_) {
            if (pool) {
                pool->stop();
            }
        }
        if (transfer_executor_ != nullptr) {
            transfer_executor_->setLocalCopyTaskRunner(nullptr);
        }
        for (auto& pool : device_memcpy_pools_) {
            if (pool) {
                pool->stop();
            }
        }
        return;
    }
    if (thread_pool_) {
        ClearAllocationAffinityPools(thread_pool_.get());
        thread_pool_->stop();
    }
    StopMemcpyThreadPool(transfer_executor_, memcpy_thread_pool_);
}

}  // namespace mooncake
