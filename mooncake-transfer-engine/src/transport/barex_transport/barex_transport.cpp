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

#include "transport/barex_transport/barex_transport.h"

#include <glog/logging.h>
#include <sys/mman.h>
#include <sys/time.h>

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdlib>
#include <future>
#include <set>

#include "common.h"
#include "config.h"
#include "memory_location.h"
#include "topology.h"
#include "transport/barex_transport/barex_planning.h"
// #include "transport/rdma_transport/rdma_context.h"
// #include "transport/rdma_transport/rdma_endpoint.h"

namespace mooncake {
using namespace accl::barex;

class EmptyCallback : public XChannelCallback {
   public:
    void OnRecvCall(XChannel *channel, char *buf, size_t len,
                    x_msg_header header) {}
};

BarexTransport::BarexTransport() {}

BarexTransport::~BarexTransport() { shutdownResources(); }

void BarexTransport::shutdownResources() {
#ifdef CONFIG_USE_BATCH_DESC_SET
    for (auto &entry : batch_desc_set_) delete entry.second;
    batch_desc_set_.clear();
#endif

    if (connector_) {
        for (const auto &ctx : client_context_list_) {
            for (auto *channel : ctx->getAllChannel()) {
                BarexResult ret = connector_->CloseChannel(
                    channel, [channel](accl::barex::Status status) {
                        LOG(INFO) << "CloseChannel() finished, s.IsOk="
                                  << status.IsOk();
                        channel->Destroy();
                    });
                if (ret != accl::barex::BAREX_SUCCESS) {
                    LOG(ERROR) << "CloseChannel() failed, ret " << ret;
                }
            }
        }
        connector_->Shutdown();
        connector_->WaitStop();
        connector_.reset();
    }

    if (listener_) {
        listener_->Shutdown();
        listener_->WaitStop();
        listener_.reset();
    }

    client_context_list_.clear();
    server_context_list_.clear();

#ifdef USE_BAREX
    // Publish no devices any more, then release the retired list. No reader
    // can hold it once the client contexts are gone.
    active_devices_cnt_.store(0, std::memory_order_release);
    delete active_devices_ptr_.exchange(nullptr, std::memory_order_acq_rel);
    for (auto *retired : retired_active_devices_) delete retired;
    retired_active_devices_.clear();
#endif

    if (server_threadpool_) {
        server_threadpool_->Shutdown();
        server_threadpool_->WaitStop();
        server_threadpool_.reset();
    }
    if (client_threadpool_) {
        client_threadpool_->Shutdown();
        client_threadpool_->WaitStop();
        client_threadpool_.reset();
    }
    if (mempool_) {
        mempool_->Shutdown();
        mempool_->WaitStop();
        mempool_.reset();
    }

    if (metadata_) {
        metadata_->removeSegmentDesc(local_server_name_);
    }
}

int BarexTransport::install(std::string &local_server_name,
                            std::shared_ptr<TransferMetadata> meta,
                            std::shared_ptr<Topology> topo) {
    if (topo == nullptr) {
        LOG(ERROR) << "BarexTransport: missing topology";
        return ERR_INVALID_ARGUMENT;
    }

    metadata_ = meta;
    local_server_name_ = local_server_name;
    local_topology_ = topo;

    const char *barex_random_dev_env = std::getenv("BAREX_USE_RANDOM_DEV");
    if (barex_random_dev_env) {
        int val = atoi(barex_random_dev_env);
        if (val != 0) {
            LOG(INFO) << "BarexTransport: use random rdma device";
            use_random_dev_ = true;
        }
    }

    const char *barex_use_cpu_env = std::getenv("ACCL_USE_CPU");
    if (barex_use_cpu_env) {
        int val = atoi(barex_use_cpu_env);
        if (val != 0) {
            LOG(INFO) << "BarexTransport: use_cpu";
            barex_use_cpu_ = true;
        }
    }

    const char *barex_local_device_env = std::getenv("ACCL_LOCAL_DEVICE");
    if (barex_local_device_env) {
        int val = atoi(barex_local_device_env);
        LOG(INFO) << "BarexTransport: set local device id " << val;
        barex_local_device_ = val;
    }

    const char *barex_print_log_env = std::getenv("ACCL_PRINT_LOG");
    if (barex_print_log_env && atoi(barex_print_log_env) != 0) {
        LOG(INFO) << "BarexTransport: enable submit timing logs";
        print_log_ = true;
    }

    auto ret = initializeRdmaResources();
    if (ret) {
        LOG(ERROR) << "BarexTransport: cannot initialize RDMA resources";
        return ret;
    }

    ret = allocateLocalSegmentID();
    if (ret) {
        LOG(ERROR) << "Transfer engine cannot be initialized: cannot "
                      "allocate local segment";
        return ret;
    }

    ret = startHandshakeDaemon(local_server_name);
    if (ret) {
        LOG(ERROR) << "BarexTransport: cannot start handshake daemon";
        return ret;
    }

    ret = metadata_->updateLocalSegmentDesc();
    if (ret) {
        LOG(ERROR) << "BarexTransport: cannot publish segments";
        return ret;
    }

    return 0;
}

int BarexTransport::registerLocalMemory(void *addr, size_t length,
                                        const std::string &name,
                                        bool remote_accessible,
                                        bool update_metadata) {
    auto &config = globalConfig();
    size_t buffer_size = config.eic_max_block_size;
    size_t remaining = length;
    void *current_ptr = addr;
    device_type dtype;

    if (name.find("cuda") != std::string::npos || name == kWildcardLocation) {
        dtype = GPU;
    } else if (name.find("cpu") != std::string::npos) {
        dtype = CPU;
    } else {
        LOG(ERROR)
            << "BarexTransport: registerLocalMemory, cannot recognize: name "
            << name << ", need include cpu or cuda in name";
        return ERR_INVALID_ARGUMENT;
    }

    bool is_gpu = dtype == GPU ? true : false;

    std::vector<void *> registered_chunks;
    while (remaining > 0) {
        size_t buffer_len = std::min(buffer_size, remaining);
        int ret =
            registerLocalMemoryBase(current_ptr, buffer_len, name,
                                    remote_accessible, update_metadata, is_gpu);
        if (ret) {
            LOG(ERROR) << "registerLocalMemoryBase failed, ret " << ret;
            for (auto it = registered_chunks.rbegin();
                 it != registered_chunks.rend(); ++it) {
                metadata_->removeLocalMemoryBuffer(*it, update_metadata);
                BarexResult rollback_result = mempool_->DeregUserMr(*it, dtype);
                if (rollback_result != BAREX_SUCCESS) {
                    LOG(ERROR) << "Failed to roll back registered memory at "
                               << *it << ", ret " << rollback_result;
                }
            }
            return ret;
        }
        registered_chunks.push_back(current_ptr);
        current_ptr = static_cast<char *>(current_ptr) + buffer_len;
        remaining -= buffer_len;
    }

    std::lock_guard<std::mutex> guard(buf_mutex_);
    if (dtype == CPU) {
        buf_length_map_.emplace(addr, std::make_pair(length, 0));
    } else {
        buf_length_map_.emplace(addr, std::make_pair(length, 1));
    }

    return 0;
}

int BarexTransport::registerLocalMemoryBase(void *addr, size_t length,
                                            const std::string &name,
                                            bool remote_accessible,
                                            bool update_metadata, bool is_gpu) {
    (void)remote_accessible;
    BufferDesc buffer_desc;
    memp_t mem;
    BarexResult result;
    device_type dtype = is_gpu ? GPU : CPU;
    result = mempool_->RegUserMr(mem, addr, length, dtype);
    if (result != BAREX_SUCCESS) {
        LOG(ERROR) << "BarexTransport: registerLocalMemory failed"
                   << ", result " << result << ", addr " << addr << ", length "
                   << length << ", name " << name;
        return ERR_ADDRESS_NOT_REGISTERED;
    } else {
        // mem.mrs is a map<device_id, ibv_mr*>. Populate lkey/rkey for ALL
        // client contexts in device_id order instead of appending in map
        // iteration order, which may be short or non-contiguous.
        int num_contexts = static_cast<int>(client_context_list_.size());
        buffer_desc.lkey.assign(num_contexts, 0);
        buffer_desc.rkey.assign(num_contexts, 0);
        int mapped = 0;
        for (auto &mr : mem.mrs) {
            int dev_id = mr.first;
            if (dev_id >= 0 && dev_id < num_contexts) {
                buffer_desc.lkey[dev_id] = mr.second->lkey;
                buffer_desc.rkey[dev_id] = mr.second->rkey;
                ++mapped;
            }
        }
        // A slot is left at 0 when this buffer has no MR on that device, which
        // is the honest answer: an lkey belongs to its device's protection
        // domain, so copying device 0's key into another slot makes every
        // transfer on that NIC fail with a protection error, and the copied
        // rkey advertises a registration the peer never made. The device
        // selectors treat a zero slot as "not eligible" instead.
        if (mapped != num_contexts) {
            LOG_FIRST_N(WARNING, 1)
                << "BarexTransport: buffer " << addr << " has MRs on "
                << mapped << " of " << num_contexts
                << " devices, the rest are excluded from device selection";
        }
        if (mapped == 0 && !mem.mrs.empty()) {
            // Every entry fell outside the context range: the SDK's device ids
            // and client_context_list_ indices disagree, so no slot can be
            // trusted and every transfer on this buffer will be rejected.
            LOG(ERROR) << "BarexTransport: none of the " << mem.mrs.size()
                       << " MR device ids maps to one of the " << num_contexts
                       << " client contexts, buffer " << addr
                       << " is unusable";
        }
    }

    auto rollback_registration = [&]() {
        BarexResult rollback_result = mempool_->DeregUserMr(addr, dtype);
        if (rollback_result != BAREX_SUCCESS) {
            LOG(ERROR) << "Failed to roll back registered memory at " << addr
                       << ", ret " << rollback_result;
        }
    };

    // Get the memory location automatically after registered MR(pinned),
    // when the name is kWildcardLocation("*").
    if (name == kWildcardLocation) {
        bool only_first_page = true;
        const std::vector<MemoryLocationEntry> entries =
            getMemoryLocation(addr, length, only_first_page);
        std::vector<void *> added_buffers;
        for (auto &entry : entries) {
            buffer_desc.name = entry.location;
            buffer_desc.addr = entry.start;
            buffer_desc.length = entry.len;
            int rc =
                metadata_->addLocalMemoryBuffer(buffer_desc, update_metadata);
            if (rc) {
                for (auto *added_addr : added_buffers) {
                    metadata_->removeLocalMemoryBuffer(added_addr,
                                                       update_metadata);
                }
                rollback_registration();
                return rc;
            }
            added_buffers.push_back(reinterpret_cast<void *>(entry.start));
        }
    } else {
        buffer_desc.name = name;
        buffer_desc.addr = (uint64_t)addr;
        buffer_desc.length = length;
        int rc = metadata_->addLocalMemoryBuffer(buffer_desc, update_metadata);
        if (rc) {
            rollback_registration();
            return rc;
        }
    }

    return 0;
}

int BarexTransport::unregisterLocalMemory(void *addr, bool update_metadata) {
    int rc = metadata_->removeLocalMemoryBuffer(addr, update_metadata);
    if (rc) return rc;

    auto &config = globalConfig();
    size_t buffer_size = config.eic_max_block_size;
    void *current_ptr = addr;
    device_type dtype;
    BarexResult result;
    size_t remaining = 0;
    memp_t mem;
    {
        std::lock_guard<std::mutex> guard(buf_mutex_);
        auto iter = buf_length_map_.find(addr);
        if (iter != buf_length_map_.end()) {
            remaining = iter->second.first;
            dtype = iter->second.second ? GPU : CPU;
            buf_length_map_.erase(iter);
        }
    }

    while (remaining > 0) {
        size_t buffer_len = std::min(buffer_size, remaining);
        if (current_ptr > addr) {
            int rc = metadata_->removeLocalMemoryBuffer(current_ptr,
                                                        update_metadata);
            if (rc) {
                LOG(WARNING) << "unregisterLocalMemory, "
                                "removeLocalMemoryBuffer failed, addr "
                             << addr;
            }
        }
        result = mempool_->DeregUserMr(current_ptr, dtype);
        if (result != BAREX_SUCCESS) {
            LOG(ERROR) << "unregisterLocalMemory, DeregUserMr, failed, ret "
                       << result << ", addr " << current_ptr;
            return -1;
        }
        current_ptr = static_cast<char *>(current_ptr) + buffer_len;
        remaining -= buffer_len;
    }

    return 0;
}

int BarexTransport::allocateLocalSegmentID() {
    auto desc = std::make_shared<SegmentDesc>();
    if (!desc) return ERR_MEMORY;
    desc->name = local_server_name_;
    desc->protocol = "barex";
    for (auto &entry : server_context_list_) {
        TransferMetadata::DeviceDesc device_desc;
        device_desc.name = entry->getCtx()->GetXDevice()->GetName();
        // TODO is barex need this?
        device_desc.lid = 0;         // entry->lid();
        device_desc.gid = "ignore";  // entry->gid();
        desc->devices.push_back(device_desc);
    }
    desc->topology = *(local_topology_.get());
    metadata_->addLocalSegment(LOCAL_SEGMENT_ID, local_server_name_,
                               std::move(desc));
    return 0;
}

int BarexTransport::registerLocalMemoryBatch(
    const std::vector<BarexTransport::BufferEntry> &buffer_list,
    const std::string &location) {
    std::vector<void *> registered_buffers;
    for (auto &buffer : buffer_list) {
        int ret = registerLocalMemory(buffer.addr, buffer.length, location,
                                      true, false);
        if (ret) {
            LOG(ERROR) << "BarexTransport: Failed to register memory: addr "
                       << buffer.addr << " length " << buffer.length;
            for (auto it = registered_buffers.rbegin();
                 it != registered_buffers.rend(); ++it) {
                unregisterLocalMemory(*it, false);
            }
            return ret;
        }
        registered_buffers.push_back(buffer.addr);
    }

    int ret = metadata_->updateLocalSegmentDesc();
    if (ret) {
        for (auto it = registered_buffers.rbegin();
             it != registered_buffers.rend(); ++it) {
            unregisterLocalMemory(*it, false);
        }
    }
    return ret;
}

int BarexTransport::unregisterLocalMemoryBatch(
    const std::vector<void *> &addr_list) {
    std::vector<std::future<int>> results;
    for (auto &addr : addr_list) {
        results.emplace_back(
            std::async(std::launch::async, [this, addr]() -> int {
                return unregisterLocalMemory(addr, false);
            }));
    }

    int first_error = 0;
    for (size_t i = 0; i < addr_list.size(); ++i) {
        int ret = results[i].get();
        if (ret) {
            LOG(WARNING) << "BarexTransport: Failed to unregister memory: addr "
                         << addr_list[i];
            if (!first_error) first_error = ret;
        }
    }
    int metadata_ret = metadata_->updateLocalSegmentDesc();
    return first_error ? first_error : metadata_ret;
}

Status BarexTransport::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest> &entries) {
    auto &batch_desc = *((BatchDesc *)(batch_id));
    if (batch_desc.task_list.size() + entries.size() > batch_desc.batch_size) {
        LOG(ERROR)
            << "BarexTransport: Exceed the limitation of current batch's "
               "capacity";
        return Status::InvalidArgument(
            "BarexTransport: Exceed the limitation of capacity, batch id: " +
            std::to_string(batch_id));
    }

    // Task construction and slice planning live in submitTransferTask() so
    // that the BatchID path and MultiTransport share one implementation.
    std::vector<TransferTask *> task_list;
    size_t task_id = batch_desc.task_list.size();
    batch_desc.task_list.resize(task_id + entries.size());
    for (size_t i = 0; i < entries.size(); ++i) {
        auto &task = batch_desc.task_list[task_id + i];
        task.batch_id = batch_id;
        task.request = &entries[i];
        task_list.push_back(&task);
    }
    return submitTransferTask(task_list);
}

Status BarexTransport::submitTransferTask(
    const std::vector<TransferTask *> &task_list) {
    const uint64_t start_time = print_log_ ? getCurrentTimeUs() : 0;
    // Completion must not be observable while slices are still being counted:
    // the submit watermark below posts early slices while slice_count is still
    // growing, so the seal bit is held off for the whole planning phase and
    // restored on every exit path (including the error ones).
    for (auto *task : task_list) Slice::unsealTaskSubmission(task);
    struct SubmissionSeal {
        const std::vector<TransferTask *> &tasks;
        ~SubmissionSeal() {
            for (auto *task : tasks) Slice::sealTaskSubmission(task);
        }
    } submission_seal{task_list};

    std::unordered_map<std::shared_ptr<BarexContext>, std::vector<Slice *>>
        slices_to_post;
    size_t slices_to_post_total = 0;
    // Keep the watermark counter in step with what is actually queued: the
    // buffer-split branches below enqueue up to three slices per plan block.
    auto queue_slice = [&](std::shared_ptr<BarexContext> &context, Slice *s) {
        slices_to_post[context].push_back(s);
        ++slices_to_post_total;
    };
    // Posting in batches of max_wr * num_qp_per_ep keeps the completion queue
    // from overflowing when one batch spans many slices.
    const size_t kSubmitWatermark = std::max<size_t>(
        1, globalConfig().max_wr * globalConfig().num_qp_per_ep);
    auto mark_prepared_failed = [&]() {
        for (auto &entry : slices_to_post) {
            for (auto *slice : entry.second) {
                slice->markFailed();
            }
        }
    };
    // A task whose planning was abandoned still has slice_count 0, so the seal
    // below would publish it as COMPLETED (0 of 0 slices). Give every such task
    // one failed unit so it reports FAILED instead of a phantom success. Tasks
    // that were planned keep their own count and are skipped.
    auto fail_unplanned_tasks = [&]() {
        for (auto *task : task_list) {
            if (__atomic_load_n(&task->slice_count, __ATOMIC_ACQUIRE) != 0)
                continue;
            if (task->batch_id) {
                toBatchDesc(task->batch_id)
                    .has_failure.store(true, std::memory_order_release);
            }
            __atomic_add_fetch(&task->slice_count, 1, __ATOMIC_ACQ_REL);
            __atomic_add_fetch(&task->failed_slice_count, 1, __ATOMIC_ACQ_REL);
            __atomic_add_fetch(&task->completion_state, 1, __ATOMIC_ACQ_REL);
        }
    };
    // fail_unplanned_tasks() skips a task that already queued slices, and
    // mark_prepared_failed() only reaches slices still in the queue. When the
    // watermark flushed that task's prefix and a later slice is abandoned, the
    // posted prefix completes and the task would publish COMPLETED with fewer
    // bytes than requested. Charge one failed unit for the abandoned tail,
    // raising slice_count with it so the task still seals into FAILED.
    auto fail_abandoned_tail = [&](TransferTask *task) {
        if (__atomic_load_n(&task->slice_count, __ATOMIC_ACQUIRE) == 0) return;
        if (task->batch_id) {
            toBatchDesc(task->batch_id)
                .has_failure.store(true, std::memory_order_release);
        }
        __atomic_add_fetch(&task->slice_count, 1, __ATOMIC_ACQ_REL);
        __atomic_add_fetch(&task->failed_slice_count, 1, __ATOMIC_ACQ_REL);
        __atomic_add_fetch(&task->completion_state, 1, __ATOMIC_ACQ_REL);
    };
    auto local_segment_desc_shared =
        metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    assert(local_segment_desc_shared.get());
    // selectDeviceByDichotomy binary-searches buffers by address, so it needs
    // a sorted copy. Cache it per thread: published descs are copy-on-write,
    // so a different pointer means a new version, and holding the source
    // pointer alive stops address reuse from faking a cache hit.
    thread_local std::shared_ptr<SegmentDesc> tl_local_src;
    thread_local std::shared_ptr<SegmentDesc> tl_local_sorted;
    if (tl_local_src != local_segment_desc_shared) {
        tl_local_src = local_segment_desc_shared;
        tl_local_sorted =
            std::make_shared<SegmentDesc>(*local_segment_desc_shared);
        std::sort(tl_local_sorted->buffers.begin(),
                  tl_local_sorted->buffers.end(),
                  [](const BufferDesc &a, const BufferDesc &b) {
                      return a.addr < b.addr;
                  });
    }
    auto local_segment_desc = tl_local_sorted;
    const int kMaxRetryCount = globalConfig().retry_cnt;
    const size_t kFragmentSize = globalConfig().fragment_limit;
    const size_t kMaxSlices = globalConfig().eic_max_slices;
    // Slice granularity. Honouring MC_SLICE_SIZE is what lets barex post wide
    // messages the way the RDMA transport does (its kBlockSize is the same
    // setting): the SDK pays a fixed cost per message, so 1 MiB as 16 x 64 KiB
    // messages is roughly half the bandwidth of the same bytes in fewer, wider
    // ones. The default stays 64 KiB, i.e. unchanged behaviour.
    const size_t kPlanningBlock = globalConfig().slice_size;

    std::unordered_map<SegmentID, std::shared_ptr<SegmentDesc>>
        segment_desc_map;
    for (size_t index = 0; index < task_list.size(); ++index) {
        assert(task_list[index]);
        auto &task = *task_list[index];
        assert(task.request);
        auto &request = *task.request;
        auto target_id = request.target_id;
        if (!segment_desc_map.count(target_id)) {
            auto shared_desc = metadata_->getSegmentDescByID(target_id);
            if (shared_desc) {
                // Same per-thread sorted-copy trick for peer descs, keyed by
                // target and invalidated by source identity.
                thread_local std::unordered_map<
                    SegmentID, std::pair<std::shared_ptr<SegmentDesc>,
                                         std::shared_ptr<SegmentDesc>>>
                    tl_peer_cache;
                auto it = tl_peer_cache.find(target_id);
                if (it != tl_peer_cache.end() &&
                    it->second.first == shared_desc) {
                    segment_desc_map[target_id] = it->second.second;
                } else {
                    auto desc = std::make_shared<SegmentDesc>(*shared_desc);
                    std::sort(desc->buffers.begin(), desc->buffers.end(),
                              [](const BufferDesc &a, const BufferDesc &b) {
                                  return a.addr < b.addr;
                              });
                    tl_peer_cache[target_id] = {shared_desc, desc};
                    segment_desc_map[target_id] = desc;
                }
            } else {
                segment_desc_map[target_id] = nullptr;
            }
        }
    }

    const bool one_target = segment_desc_map.size() == 1;
    const SegmentID single_target_id =
        one_target ? segment_desc_map.begin()->first : 0;
    // Flush everything pending. Returns non-zero if any post failed; the
    // failing entries have already been handed to the runtime, so there is
    // nothing left to mark here.
    auto flush_slices = [&]() {
        int flush_ret = 0;
        for (auto &entry : slices_to_post) {
            int ret = one_target
                          ? entry.first->submitPostSend(entry.second,
                                                        single_target_id)
                          : entry.first->submitPostSend(entry.second);
            if (ret) flush_ret = ret;
        }
        slices_to_post.clear();
        slices_to_post_total = 0;
        return flush_ret;
    };

    int last_local_buffer_id = -1;
    int last_peer_buffer_id = -1;
    int last_local_device_id = -1;
    int last_peer_device_id = -1;
    for (size_t index = 0; index < task_list.size(); ++index) {
        auto &task = *task_list[index];
        auto &request = *task.request;
        SegmentID target_id = request.target_id;
        auto peer_segment_desc = segment_desc_map[target_id];
        if (!peer_segment_desc) {
            LOG(ERROR) << "peer_segment_desc not found for target_id "
                       << target_id;
            mark_prepared_failed();
            fail_unplanned_tasks();
            return Status::InvalidArgument(
                "BarexTransport: peer_segment_desc not found");
        }

        // Cut the request into blocks of about MC_SLICE_SIZE (rounded up to
        // 4KB) so consecutive slices stay aligned, capped by eic_max_slices and
        // by the registration chunk size.
        const size_t kRegChunkMax = globalConfig().eic_max_block_size;
        const barex::SlicePlan plan = barex::planSlices(
            request.length, kMaxSlices, kRegChunkMax, kPlanningBlock);
        const size_t kBlockSize = plan.block_size;

        // Resolve the whole request once. When both ends land inside a single
        // buffer the split decision is identical for every slice, which
        // replaces num_slices device lookups with one.
        //
        // nic_hint is an index into the local HCA list; turn it into the name
        // Topology understands, exactly like the RDMA transport does, so the
        // bench flag keeps one meaning across backends.
        const std::string_view local_hint = nicHintName(request.nic_hint);
        int req_local_buf = -1, req_local_dev = -1;
        int req_peer_buf = -1, req_peer_dev = -1;
        bool req_cache_valid = false;
        bool multi_device = false;
        const std::vector<int> *active_devs = nullptr;
        {
            int tmp_last_local_buf = last_local_buffer_id;
            int tmp_last_local_dev = last_local_device_id;
            int tmp_last_peer_buf = last_peer_buffer_id;
            int tmp_last_peer_dev = last_peer_device_id;
            int ret_local = selectDeviceByDichotomy(
                local_segment_desc.get(), (uint64_t)request.source,
                request.length, local_hint, req_local_buf, req_local_dev,
                tmp_last_local_buf, tmp_last_local_dev, true,
                request.advise_retry_cnt);
            if (ret_local == 0) {
                int ret_peer = selectDeviceByDichotomy(
                    peer_segment_desc.get(), request.target_offset,
                    request.length, std::string_view{}, req_peer_buf,
                    req_peer_dev, tmp_last_peer_buf, tmp_last_peer_dev, false,
                    request.advise_retry_cnt);
                if (ret_peer == 0 && req_local_dev >= 0 &&
                    req_local_dev <
                        static_cast<int>(client_context_list_.size()) &&
                    client_context_list_[req_local_dev]->active()) {
                    last_local_buffer_id = tmp_last_local_buf;
                    last_local_device_id = tmp_last_local_dev;
                    last_peer_buffer_id = tmp_last_peer_buf;
                    last_peer_device_id = tmp_last_peer_dev;
                    req_cache_valid = true;
                    // A request wide enough to need several slices can spread
                    // over several NICs: without the round-robin below a
                    // 256MB request would only ever touch one of them. A
                    // nic_hint pins the request to one NIC and disables it.
                    if (plan.slice_count > 1 && local_hint.empty()) {
                        active_devs =
                            active_devices_ptr_.load(std::memory_order_acquire);
                        multi_device = active_devs && active_devs->size() > 1;
                    }
                }
            }
        }

        for (uint64_t offset = 0; offset < request.length;
             offset += kBlockSize) {
            Slice *slice = getSliceCache().allocate();
            assert(slice);
            // Fold the trailing fragment into the last slice instead of
            // emitting one more tiny transfer, but never past the chunk cap.
            const bool merge_final_slice = barex::mergeFinalSlice(
                request.length, offset, kBlockSize, kFragmentSize,
                kRegChunkMax);

            slice->source_addr = (char *)request.source + offset;
            slice->length =
                merge_final_slice ? request.length - offset : kBlockSize;
            slice->opcode = request.opcode;
            slice->rdma.dest_addr = request.target_offset + offset;
            slice->rdma.retry_cnt = request.advise_retry_cnt;
            slice->rdma.max_retry_cnt = kMaxRetryCount;
            slice->task = &task;
            slice->target_id = request.target_id;
            slice->status = Slice::PENDING;
            slice->ts = 0;
            task.slice_list.push_back(slice);

            int peer_buffer_id = -1, extra_peer_buffer_id = 0,
                peer_device_id = -1;
            int local_buffer_id = -1, extra_local_buffer_id = 0, device_id = -1,
                retry_cnt = request.advise_retry_cnt;
            bool found_device = false;

            // Fast path: both ends fit in one buffer each, so the cached
            // request-level selection applies to this slice unchanged.
            if (req_cache_valid) {
                local_buffer_id = req_local_buf;
                peer_buffer_id = req_peer_buf;
                peer_device_id = req_peer_dev;

                if (multi_device) {
                    const size_t slice_idx = offset / kBlockSize;
                    device_id =
                        (*active_devs)[slice_idx % active_devs->size()];
                } else {
                    device_id = req_local_dev;
                }
                // BAREX_USE_RANDOM_DEV has to apply here as well, otherwise
                // the knob only affects requests that miss the fast path, but
                // it must not override an explicit nic_hint.
                if (use_random_dev_ && local_hint.empty())
                    device_id = GetRandomDevice();
                // A round-robin or random pick can land on a NIC that has
                // no MR for this buffer; fall back to the device resolved
                // for the request, which the selector already filtered.
                const auto &local_keys =
                    local_segment_desc->buffers[local_buffer_id].lkey;
                if (device_id < 0 ||
                    device_id >=
                        static_cast<int>(client_context_list_.size()) ||
                    !barex::deviceHasKey(local_keys, device_id) ||
                    !client_context_list_[device_id]->active()) {
                    device_id = req_local_dev;
                }

                auto &context = client_context_list_[device_id];
                slice->rdma.source_lkey = local_keys[device_id];
                slice->rdma.lkey_index = device_id;
                slice->dest_rkeys =
                    peer_segment_desc->buffers[peer_buffer_id].rkey;
                queue_slice(context, slice);
                task.total_bytes += slice->length;
                __sync_fetch_and_add(&task.slice_count, 1);
                found_device = true;

                if (slices_to_post_total >= kSubmitWatermark) {
                    if (flush_slices()) {
                        fail_abandoned_tail(&task);
                        fail_unplanned_tasks();
                        return Status::InvalidArgument(
                            "submitPostSend failed");
                    }
                }
                if (merge_final_slice) break;
                continue;
            }

            while (retry_cnt < kMaxRetryCount) {
                int ret = selectDeviceByDichotomy(
                    local_segment_desc.get(), (uint64_t)slice->source_addr,
                    slice->length, local_hint, local_buffer_id, device_id,
                    last_local_buffer_id, last_local_device_id, true,
                    retry_cnt++);
                if (ret) {
                    if (ret == 2) {
                        // Served from the last-buffer cache.
                    } else if (ret == ERR_ADDRESS_NOT_REGISTERED) {
                        LOG(WARNING)
                            << "local_segment_desc selectDevice failed";
                        continue;
                    } else {
                        // need 2 blocks
                        extra_local_buffer_id = local_buffer_id + 1;
                    }
                }
                ret = selectDeviceByDichotomy(
                    peer_segment_desc.get(), slice->rdma.dest_addr,
                    slice->length, std::string_view{}, peer_buffer_id,
                    peer_device_id, last_peer_buffer_id, last_peer_device_id,
                    false, slice->rdma.retry_cnt);
                if (ret) {
                    if (ret == 2) {
                        // Served from the last-buffer cache.
                    } else if (ret == ERR_ADDRESS_NOT_REGISTERED) {
                        LOG(WARNING) << "peer_segment_desc selectDevice failed";
                        continue;
                    } else {
                        // need 2 blocks
                        extra_peer_buffer_id = peer_buffer_id + 1;
                    }
                }
                assert(device_id >= 0);
                if (device_id >=
                        static_cast<int>(client_context_list_.size()) ||
                    (use_random_dev_ && local_hint.empty())) {
                    device_id = GetRandomDevice();
                }
                auto &context = client_context_list_[device_id];
                assert(context.get());
                if (!context->active()) continue;
                assert(local_buffer_id >= 0 &&
                       static_cast<size_t>(local_buffer_id) <
                           local_segment_desc->buffers.size());
                assert(extra_local_buffer_id >= 0 &&
                       static_cast<size_t>(extra_local_buffer_id) <
                           local_segment_desc->buffers.size());
                assert(
                    local_segment_desc->buffers[local_buffer_id].lkey.size() ==
                    client_context_list_.size());
                // BAREX_USE_RANDOM_DEV can land on a NIC that has no MR for
                // one of the buffers this slice spans; the selector only
                // guarantees the key for the device it returns. Retry instead
                // of posting a key we do not own.
                const auto &local_keys =
                    local_segment_desc->buffers[local_buffer_id].lkey;
                const auto &extra_keys =
                    extra_local_buffer_id
                        ? local_segment_desc->buffers[extra_local_buffer_id]
                              .lkey
                        : local_keys;
                if (!barex::deviceHasKey(local_keys, device_id) ||
                    (extra_local_buffer_id &&
                     !barex::deviceHasKey(extra_keys, device_id))) {
                    continue;
                }
                assert(context->getCtx()->GetXDevice()->GetId() == device_id);
                // 4 types, local:peer = 1:1, 1:2, 2:1, 2:2
                if (!extra_local_buffer_id && !extra_peer_buffer_id) {  // 1:1
                    slice->rdma.source_lkey =
                        local_segment_desc->buffers[local_buffer_id]
                            .lkey[device_id];
                    slice->rdma.lkey_index = device_id;
                    slice->dest_rkeys =
                        peer_segment_desc->buffers[peer_buffer_id].rkey;
                    queue_slice(context, slice);
                    task.total_bytes += slice->length;
                    __sync_fetch_and_add(&task.slice_count, 1);
                    found_device = true;
                    break;
                } else if (!extra_local_buffer_id &&
                           extra_peer_buffer_id) {  // 1:2
                    auto &first_peer_buffer_desc =
                        peer_segment_desc.get()->buffers[peer_buffer_id];
                    auto &last_peer_buffer_desc =
                        peer_segment_desc.get()->buffers[extra_peer_buffer_id];
                    size_t first_length = first_peer_buffer_desc.addr +
                                          first_peer_buffer_desc.length -
                                          slice->rdma.dest_addr;
                    size_t last_length = slice->rdma.dest_addr + slice->length -
                                         last_peer_buffer_desc.addr;
                    assert(first_length + last_length == slice->length);
                    // add first part
                    slice->length = first_length;
                    slice->rdma.source_lkey =
                        local_segment_desc->buffers[local_buffer_id]
                            .lkey[device_id];
                    slice->rdma.lkey_index = device_id;
                    slice->dest_rkeys =
                        peer_segment_desc->buffers[peer_buffer_id].rkey;
                    queue_slice(context, slice);
                    task.total_bytes += first_length;
                    __sync_fetch_and_add(&task.slice_count, 1);
                    // add last part
                    Slice *last_slice = getSliceCache().allocate();
                    last_slice->source_addr =
                        (char *)request.source + offset + first_length;
                    last_slice->length = last_length;
                    last_slice->opcode = request.opcode;
                    last_slice->rdma.dest_addr =
                        request.target_offset + offset + first_length;
                    last_slice->rdma.retry_cnt = 0;
                    last_slice->rdma.max_retry_cnt = kMaxRetryCount;
                    last_slice->task = &task;
                    last_slice->target_id = request.target_id;
                    last_slice->ts = 0;
                    last_slice->status = Slice::PENDING;
                    task.slice_list.push_back(last_slice);
                    last_slice->rdma.source_lkey =
                        local_segment_desc->buffers[local_buffer_id]
                            .lkey[device_id];
                    last_slice->rdma.lkey_index = device_id;
                    last_slice->dest_rkeys =
                        peer_segment_desc->buffers[extra_peer_buffer_id].rkey;
                    queue_slice(context, last_slice);
                    task.total_bytes += last_length;
                    __sync_fetch_and_add(&task.slice_count, 1);
                    found_device = true;
                    break;
                } else if (extra_local_buffer_id &&
                           !extra_peer_buffer_id) {  // 2:1
                    auto &first_local_buffer_desc =
                        local_segment_desc.get()->buffers[local_buffer_id];
                    auto &last_local_buffer_desc =
                        local_segment_desc.get()
                            ->buffers[extra_local_buffer_id];
                    size_t first_length = first_local_buffer_desc.addr +
                                          first_local_buffer_desc.length -
                                          (size_t)slice->source_addr;
                    size_t last_length = (size_t)slice->source_addr +
                                         slice->length -
                                         last_local_buffer_desc.addr;
                    assert(first_length + last_length == slice->length);
                    // add first part
                    slice->length = first_length;
                    slice->rdma.source_lkey =
                        local_segment_desc->buffers[local_buffer_id]
                            .lkey[device_id];
                    slice->rdma.lkey_index = device_id;
                    slice->dest_rkeys =
                        peer_segment_desc->buffers[peer_buffer_id].rkey;
                    queue_slice(context, slice);
                    task.total_bytes += first_length;
                    __sync_fetch_and_add(&task.slice_count, 1);
                    // add last part
                    Slice *last_slice = getSliceCache().allocate();
                    last_slice->source_addr =
                        (char *)request.source + offset + first_length;
                    last_slice->length = last_length;
                    last_slice->opcode = request.opcode;
                    last_slice->rdma.dest_addr =
                        request.target_offset + offset + first_length;
                    last_slice->rdma.retry_cnt = 0;
                    last_slice->rdma.max_retry_cnt = kMaxRetryCount;
                    last_slice->task = &task;
                    last_slice->target_id = request.target_id;
                    last_slice->ts = 0;
                    last_slice->status = Slice::PENDING;
                    task.slice_list.push_back(last_slice);
                    last_slice->rdma.source_lkey =
                        local_segment_desc->buffers[extra_local_buffer_id]
                            .lkey[device_id];
                    last_slice->rdma.lkey_index = device_id;
                    last_slice->dest_rkeys =
                        peer_segment_desc->buffers[peer_buffer_id].rkey;
                    queue_slice(context, last_slice);
                    task.total_bytes += last_length;
                    __sync_fetch_and_add(&task.slice_count, 1);
                    found_device = true;
                    break;
                } else {  // 2:2
                    auto &first_local_buffer_desc =
                        local_segment_desc.get()->buffers[local_buffer_id];
                    auto &last_local_buffer_desc =
                        local_segment_desc.get()
                            ->buffers[extra_local_buffer_id];
                    size_t first_local_length = first_local_buffer_desc.addr +
                                                first_local_buffer_desc.length -
                                                (size_t)slice->source_addr;
                    size_t last_local_length = (size_t)slice->source_addr +
                                               slice->length -
                                               last_local_buffer_desc.addr;
                    assert(first_local_length + last_local_length ==
                           slice->length);
                    auto &first_peer_buffer_desc =
                        peer_segment_desc.get()->buffers[peer_buffer_id];
                    auto &last_peer_buffer_desc =
                        peer_segment_desc.get()->buffers[extra_peer_buffer_id];
                    size_t first_peer_length = first_peer_buffer_desc.addr +
                                               first_peer_buffer_desc.length -
                                               slice->rdma.dest_addr;
                    size_t last_peer_length = slice->rdma.dest_addr +
                                              slice->length -
                                              last_peer_buffer_desc.addr;
                    assert(first_peer_length + last_peer_length ==
                           slice->length);
                    if (first_local_length == first_peer_length) {
                        // add first part
                        slice->length = first_local_length;
                        slice->rdma.source_lkey =
                            local_segment_desc->buffers[local_buffer_id]
                                .lkey[device_id];
                        slice->rdma.lkey_index = device_id;
                        slice->dest_rkeys =
                            peer_segment_desc->buffers[peer_buffer_id].rkey;
                        queue_slice(context, slice);
                        task.total_bytes += first_local_length;
                        __sync_fetch_and_add(&task.slice_count, 1);
                        // add last part
                        Slice *last_slice = getSliceCache().allocate();
                        last_slice->source_addr = (char *)request.source +
                                                  offset + first_local_length;
                        last_slice->length = last_local_length;
                        last_slice->opcode = request.opcode;
                        last_slice->rdma.dest_addr =
                            request.target_offset + offset + first_local_length;
                        last_slice->rdma.retry_cnt = 0;
                        last_slice->rdma.max_retry_cnt = kMaxRetryCount;
                        last_slice->task = &task;
                        last_slice->target_id = request.target_id;
                        last_slice->ts = 0;
                        last_slice->status = Slice::PENDING;
                        task.slice_list.push_back(last_slice);
                        last_slice->rdma.source_lkey =
                            local_segment_desc->buffers[extra_local_buffer_id]
                                .lkey[device_id];
                        last_slice->rdma.lkey_index = device_id;
                        last_slice->dest_rkeys =
                            peer_segment_desc->buffers[extra_peer_buffer_id]
                                .rkey;
                        queue_slice(context, last_slice);
                        task.total_bytes += last_local_length;
                        __sync_fetch_and_add(&task.slice_count, 1);
                    } else if (first_local_length > first_peer_length) {
                        // add first part
                        slice->length = first_peer_length;
                        slice->rdma.source_lkey =
                            local_segment_desc->buffers[local_buffer_id]
                                .lkey[device_id];
                        slice->rdma.lkey_index = device_id;
                        slice->dest_rkeys =
                            peer_segment_desc->buffers[peer_buffer_id].rkey;
                        queue_slice(context, slice);
                        task.total_bytes += first_peer_length;
                        __sync_fetch_and_add(&task.slice_count, 1);
                        // add second part
                        Slice *second_slice = getSliceCache().allocate();
                        second_slice->source_addr =
                            (char *)request.source + offset + first_peer_length;
                        second_slice->length =
                            first_local_length - first_peer_length;
                        second_slice->opcode = request.opcode;
                        second_slice->rdma.dest_addr =
                            request.target_offset + offset + first_peer_length;
                        second_slice->rdma.retry_cnt = 0;
                        second_slice->rdma.max_retry_cnt = kMaxRetryCount;
                        second_slice->task = &task;
                        second_slice->target_id = request.target_id;
                        second_slice->ts = 0;
                        second_slice->status = Slice::PENDING;
                        task.slice_list.push_back(second_slice);
                        second_slice->rdma.source_lkey =
                            local_segment_desc->buffers[local_buffer_id]
                                .lkey[device_id];
                        second_slice->rdma.lkey_index = device_id;
                        second_slice->dest_rkeys =
                            peer_segment_desc->buffers[extra_peer_buffer_id]
                                .rkey;
                        queue_slice(context, second_slice);
                        task.total_bytes +=
                            first_local_length - first_peer_length;
                        __sync_fetch_and_add(&task.slice_count, 1);
                        // add last part
                        Slice *last_slice = getSliceCache().allocate();
                        last_slice->source_addr = (char *)request.source +
                                                  offset + first_local_length;
                        last_slice->length = last_local_length;
                        last_slice->opcode = request.opcode;
                        last_slice->rdma.dest_addr =
                            request.target_offset + offset + first_local_length;
                        last_slice->rdma.retry_cnt = 0;
                        last_slice->rdma.max_retry_cnt = kMaxRetryCount;
                        last_slice->task = &task;
                        last_slice->target_id = request.target_id;
                        last_slice->ts = 0;
                        last_slice->status = Slice::PENDING;
                        task.slice_list.push_back(last_slice);
                        last_slice->rdma.source_lkey =
                            local_segment_desc->buffers[extra_local_buffer_id]
                                .lkey[device_id];
                        last_slice->rdma.lkey_index = device_id;
                        last_slice->dest_rkeys =
                            peer_segment_desc->buffers[extra_peer_buffer_id]
                                .rkey;
                        queue_slice(context, last_slice);
                        task.total_bytes += last_local_length;
                        __sync_fetch_and_add(&task.slice_count, 1);
                    } else {
                        // first_local_length < first_peer_length
                        // add first part
                        slice->length = first_local_length;
                        slice->rdma.source_lkey =
                            local_segment_desc->buffers[local_buffer_id]
                                .lkey[device_id];
                        slice->rdma.lkey_index = device_id;
                        slice->dest_rkeys =
                            peer_segment_desc->buffers[peer_buffer_id].rkey;
                        queue_slice(context, slice);
                        task.total_bytes += first_local_length;
                        __sync_fetch_and_add(&task.slice_count, 1);
                        // add second part
                        Slice *second_slice = getSliceCache().allocate();
                        second_slice->source_addr = (char *)request.source +
                                                    offset + first_local_length;
                        second_slice->length =
                            first_peer_length - first_local_length;
                        second_slice->opcode = request.opcode;
                        second_slice->rdma.dest_addr =
                            request.target_offset + offset + first_local_length;
                        second_slice->rdma.retry_cnt = 0;
                        second_slice->rdma.max_retry_cnt = kMaxRetryCount;
                        second_slice->task = &task;
                        second_slice->target_id = request.target_id;
                        second_slice->ts = 0;
                        second_slice->status = Slice::PENDING;
                        task.slice_list.push_back(second_slice);
                        second_slice->rdma.source_lkey =
                            local_segment_desc->buffers[extra_local_buffer_id]
                                .lkey[device_id];
                        second_slice->rdma.lkey_index = device_id;
                        second_slice->dest_rkeys =
                            peer_segment_desc->buffers[peer_buffer_id].rkey;
                        queue_slice(context, second_slice);
                        task.total_bytes +=
                            first_peer_length - first_local_length;
                        __sync_fetch_and_add(&task.slice_count, 1);
                        // add last part
                        Slice *last_slice = getSliceCache().allocate();
                        last_slice->source_addr =
                            (char *)request.source + offset + first_peer_length;
                        last_slice->length = last_peer_length;
                        last_slice->opcode = request.opcode;
                        last_slice->rdma.dest_addr =
                            request.target_offset + offset + first_peer_length;
                        last_slice->rdma.retry_cnt = 0;
                        last_slice->rdma.max_retry_cnt = kMaxRetryCount;
                        last_slice->task = &task;
                        last_slice->target_id = request.target_id;
                        last_slice->ts = 0;
                        last_slice->status = Slice::PENDING;
                        task.slice_list.push_back(last_slice);
                        last_slice->rdma.source_lkey =
                            local_segment_desc->buffers[extra_local_buffer_id]
                                .lkey[device_id];
                        last_slice->rdma.lkey_index = device_id;
                        last_slice->dest_rkeys =
                            peer_segment_desc->buffers[extra_peer_buffer_id]
                                .rkey;
                        queue_slice(context, last_slice);
                        task.total_bytes += last_peer_length;
                        __sync_fetch_and_add(&task.slice_count, 1);
                    }
                    found_device = true;
                    break;
                }
            }
            if (!found_device) {
                auto source_addr = slice->source_addr;
                // Do not deallocate slices already queued in slices_to_post
                // here: every slice is also recorded in its owning
                // TransferTask::slice_list right after allocation, and
                // ~TransferTask() returns everything in slice_list to the
                // cache exactly once. Deallocating here double-frees them
                // into ThreadLocalSliceCache, letting a later allocate()
                // hand the same Slice* to two unrelated transfers.
                LOG(ERROR)
                    << "Memory region not registered by any active device(s): "
                    << source_addr;
                fail_abandoned_tail(&task);
                mark_prepared_failed();
                fail_unplanned_tasks();
                return Status::AddressNotRegistered(
                    "Memory region not registered by any active device(s): " +
                    std::to_string(reinterpret_cast<uintptr_t>(source_addr)));
            }

            if (slices_to_post_total >= kSubmitWatermark) {
                if (flush_slices()) {
                    fail_abandoned_tail(&task);
                    fail_unplanned_tasks();
                    return Status::InvalidArgument("submitPostSend failed");
                }
            }
            if (merge_final_slice) break;
        }
    }
    const uint64_t prepare_done_time = print_log_ ? getCurrentTimeUs() : 0;

    for (auto it = slices_to_post.begin(); it != slices_to_post.end(); ++it) {
        int ret = one_target
                      ? it->first->submitPostSend(it->second, single_target_id)
                      : it->first->submitPostSend(it->second);
        if (ret) {
            for (++it; it != slices_to_post.end(); ++it) {
                for (auto *slice : it->second) {
                    slice->markFailed();
                }
            }
            fail_unplanned_tasks();
            return Status::InvalidArgument("submitPostSend failed");
        }
    }
    if (print_log_) {
        LOG(INFO) << "submitTransferTask: " << task_list.size()
                  << " task(s), prepare cost "
                  << (prepare_done_time - start_time) << " us, submit cost "
                  << (getCurrentTimeUs() - prepare_done_time) << " us";
    }
    return Status::OK();
}

Status BarexTransport::getTransferStatus(BatchID batch_id,
                                         std::vector<TransferStatus> &status) {
    auto &batch_desc = *((BatchDesc *)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    status.resize(task_count);
    for (size_t task_id = 0; task_id < task_count; task_id++) {
        auto &task = batch_desc.task_list[task_id];
        uint64_t success_slice_count =
            __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
        uint64_t failed_slice_count =
            __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
        // Completion counters publish the preceding byte updates.
        status[task_id].transferred_bytes =
            __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
        // The submit path posts slices while slice_count is still growing, so
        // a matching count only means "finished" once submission is sealed.
        const uint64_t completion_state =
            __atomic_load_n(&task.completion_state, __ATOMIC_ACQUIRE);
        if ((completion_state & Slice::kCompletionSealBit) &&
            success_slice_count + failed_slice_count == task.slice_count) {
            if (failed_slice_count) {
                status[task_id].s = TransferStatusEnum::FAILED;
            } else {
                status[task_id].s = TransferStatusEnum::COMPLETED;
            }
            task.is_finished = true;
        } else {
            status[task_id].s = TransferStatusEnum::WAITING;
        }
    }
    return Status::OK();
}

Status BarexTransport::getTransferStatus(BatchID batch_id, size_t task_id,
                                         TransferStatus &status) {
    auto &batch_desc = *((BatchDesc *)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    if (task_id >= task_count) {
        return Status::InvalidArgument(
            "BarexTransport::getTransportStatus invalid argument, batch id: " +
            std::to_string(batch_id));
    }
    auto &task = batch_desc.task_list[task_id];
    uint64_t success_slice_count =
        __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
    uint64_t failed_slice_count =
        __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
    // Completion counters publish the preceding byte updates.
    status.transferred_bytes =
        __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
    // See the batch overload: unsealed submissions are still being counted.
    const uint64_t completion_state =
        __atomic_load_n(&task.completion_state, __ATOMIC_ACQUIRE);
    if ((completion_state & Slice::kCompletionSealBit) &&
        success_slice_count + failed_slice_count == task.slice_count) {
        if (failed_slice_count)
            status.s = TransferStatusEnum::FAILED;
        else
            status.s = TransferStatusEnum::COMPLETED;
        task.is_finished = true;
    } else {
        status.s = TransferStatusEnum::WAITING;
    }
    return Status::OK();
}

BarexTransport::SegmentID BarexTransport::getSegmentID(
    const std::string &segment_name) {
    return metadata_->getSegmentID(segment_name);
}

Status BarexTransport::OpenChannel(const std::string &segment_name,
                                   SegmentID sid) {
    // Reuse only when *every* client context still holds its full set of QPs
    // for this sid. Short-circuiting on a single surviving channel would pin
    // the stale peer port forever after the peer restarts, and would never
    // rebuild the QPs of a NIC whose channels were dropped.
    bool all_channels_ready = true;
    for (auto ctx : client_context_list_) {
        int device_id = ctx->getCtx()->GetXDevice()->GetId();
        if (ctx->getChannelCount(sid, device_id) < ctx->getQpNum()) {
            all_channels_ready = false;
            break;
        }
    }
    if (all_channels_ready) {
        VLOG(1) << "BarexTransport::OpenChannel, reusing existing channels "
                   "for sid="
                << sid << " segment=" << segment_name;
        return Status::OK();
    }

    auto [ip, port] = parseHostNameWithPort(segment_name);

    // Resolve the segment name to the peer's real IP through the metadata RPC,
    // the same way TransferMetadata::sendHandshake() does. The local hostname
    // may be an arbitrary identifier (e.g. "pod0") while the connector only
    // accepts numeric addresses (it uses inet_pton).
    {
        TransferMetadata::RpcMetaDesc rpc_meta;
        if (metadata_->getRpcMetaEntry(segment_name, rpc_meta) == 0) {
            ip = rpc_meta.ip_or_host_name;
        } else {
            // Fallback for P2P handshake mode or plain DNS names.
            struct addrinfo hints, *result = nullptr;
            memset(&hints, 0, sizeof(hints));
            hints.ai_family = AF_INET;
            hints.ai_socktype = SOCK_STREAM;
            if (getaddrinfo(ip.c_str(), nullptr, &hints, &result) == 0 &&
                result) {
                char ipstr[INET_ADDRSTRLEN];
                auto *sa =
                    reinterpret_cast<struct sockaddr_in *>(result->ai_addr);
                inet_ntop(AF_INET, &sa->sin_addr, ipstr, sizeof(ipstr));
                ip = ipstr;
                freeaddrinfo(result);
            }
        }
    }

    HandShakeDesc local_desc, peer_desc;
#ifdef USE_BAREX
    local_desc.barex_port = getLocalPort();
#endif

    int rc = metadata_->sendHandshake(segment_name, local_desc, peer_desc);
    if (rc) return Status::Socket("sendHandshake failed");
    if (!peer_desc.reply_msg.empty()) {
        LOG(ERROR) << "Reject the handshake request by peer " << segment_name;
        return Status::Socket("empty peer_desc");
    } else {
        LOG(INFO) << "Handshake finish, get peer_server " << segment_name << ":"
#ifdef USE_BAREX
                  << peer_desc.barex_port;
        setPeerPort(peer_desc.barex_port);
#endif
    }

    int client_ctx_cnt = client_context_list_.size();
    int total_channels = client_ctx_cnt * client_context_list_[0]->getQpNum();
    std::vector<XChannel *> channels;
    static std::mutex push_channel_mtx;
    int retry_cnt = 3;
    const char *barex_connect_retry_cnt = std::getenv("ACCL_CONN_RETRY_CNT");
    if (barex_connect_retry_cnt) {
        int val = atoi(barex_connect_retry_cnt);
        if (val > 0) {
            LOG(INFO) << "BarexTransport::OpenChannel, set barex retry cnt "
                      << val;
            retry_cnt = val;
        }
    }
    // Connect serially: the connector has a TCP timeout per attempt, so a
    // partial batch would block the whole set anyway. Retry generously
    // because a peer may still be bringing its listener up.
    int retry_total = total_channels * retry_cnt;
    LOG(INFO) << "BarexTransport::OpenChannel, need total_channels "
              << total_channels << ", will retry " << retry_total << " times";
    for (int i = 0; i < retry_total; i++) {
        // Held by shared_ptr: Connect() is asynchronous, so a late callback
        // must not touch a latch that the loop body already destroyed.
        auto connect_latch = std::make_shared<CountDownLatch>(1);
        BarexResult result = connector_->Connect(
            ip, getPeerPort(),
            [=, &channels](XChannel *channel, accl::barex::Status s) {
                if (!s.IsOk()) {
                    LOG(ERROR) << "BarexTransport::OpenChannel failed, loop "
                               << i + 1 << ", error=" << s.ErrMsg();
                } else {
                    std::unique_lock<std::mutex> lk(push_channel_mtx);
                    channels.push_back(channel);
                    LOG(INFO) << "BarexTransport::OpenChannel "
                              << channels.size() << "/" << total_channels;
                }
                connect_latch->CountDown();
            });
        if (result != BAREX_SUCCESS) {
            LOG(ERROR) << "BarexTransport::OpenChannel failed, loop " << i + 1
                       << ", result=" << result;
            connect_latch->CountDown();
        }
        connect_latch->Wait();
        if ((int)channels.size() == total_channels) {
            LOG(INFO) << "BarexTransport::OpenChannel success, connect "
                      << total_channels << " channels within " << i + 1
                      << " loops";
            break;
        }
    }
    if ((int)channels.size() != total_channels) {
        LOG(ERROR) << "BarexTransport::OpenChannel failed, need "
                   << total_channels << " but got " << channels.size();
        for (auto channel : channels) {
            BarexResult result = connector_->CloseChannel(
                channel,
                [channel](accl::barex::Status s) { channel->Destroy(); });
            if (result != BAREX_SUCCESS) {
                LOG(ERROR) << "BarexTransport::OpenChannel failed, "
                              "CloseChannel failed, result="
                           << result;
            }
        }
        return Status::InvalidArgument("connect failed");
    }
    std::vector<int> newly_active;
    for (auto channel : channels) {
        int idx = channel->GetContext()->GetXDevice()->GetId();
        assert(client_context_list_[idx]->getCtx()->GetXDevice()->GetId() ==
               idx);
        client_context_list_[idx]->addChannel(sid, idx, channel);
        if (!client_context_list_[idx]->active()) {
            client_context_list_[idx]->setactive();
            newly_active.push_back(idx);
            LOG(INFO) << "BarexTransport::OpenChannel, set context active, id="
                      << idx;
        }
    }
    // Publish the device list RCU-style: only this cold path takes the write
    // mutex, while GetRandomDevice() and the submit round-robin stay lock-free
    // on the immutable vector.
    if (!newly_active.empty()) {
        std::lock_guard<std::mutex> lk(active_devices_write_mtx_);
        auto *old_ptr = active_devices_ptr_.load(std::memory_order_acquire);
        auto *new_vec =
            old_ptr ? new std::vector<int>(*old_ptr) : new std::vector<int>();
        for (int id : newly_active) {
            if (std::find(new_vec->begin(), new_vec->end(), id) ==
                new_vec->end()) {
                new_vec->push_back(id);
            }
        }
        active_devices_ptr_.store(new_vec, std::memory_order_release);
        active_devices_cnt_.store(static_cast<int>(new_vec->size()),
                                  std::memory_order_release);
        // Retire, do not free: a submit thread that loaded the old pointer may
        // still be dereferencing it, and openSegment() is not serialised with
        // in-flight transfers. Released in shutdownResources().
        if (old_ptr) retired_active_devices_.push_back(old_ptr);
    }
    return Status::OK();
}

Status BarexTransport::CheckStatus(SegmentID sid) {
    bool status = 0;
    for (auto ctx : client_context_list_) {
        int ret = ctx->checkStatus(sid);
        if (ret) {
            LOG(INFO) << "checkStatus failed in ctx" << ctx
                      << ", bad channel cnt=" << ret;
            status = 1;
        }
    }
    if (!status) {
        LOG(ERROR) << "CheckStatus for sid " << sid << " failed";
        return Status::InvalidArgument("sid status error");
    }
    return Status::OK();
}

int BarexTransport::onSetupRdmaConnections(const HandShakeDesc &peer_desc,
                                           HandShakeDesc &local_desc) {
#ifdef USE_BAREX
    local_desc.barex_port = getLocalPort();
#endif
    return 0;
}

int BarexTransport::initializeRdmaResources() {
    auto hca_list = local_topology_->getHcaList();
    BarexResult result;
    XDeviceManager *manager = nullptr;
    XThreadpool *server_threadpool = nullptr;
    XThreadpool *client_threadpool = nullptr;
    XSimpleMempool *mempool = nullptr;
    result = XDeviceManager::Singleton(manager);
    if (result != BAREX_SUCCESS) {
        LOG(ERROR) << "BarexTransport: Create XDeviceManager failed";
        return ERR_DEVICE_NOT_FOUND;
    }
    std::vector<XDevice *> devices = manager->AllDevices();
    if (devices.size() <= 0) {
        LOG(ERROR) << "BarexTransport: No available RNIC";
        return ERR_DEVICE_NOT_FOUND;
    } else {
        LOG(INFO) << devices.size() << " rdma devices found";
    }
    result = XSimpleMempool::NewInstance(mempool, "barex-mempool", devices);
    if (result != BAREX_SUCCESS) {
        LOG(ERROR) << "BarexTransport: Create XSimpleMempool failed";
        return ERR_INVALID_ARGUMENT;
    }
    mempool_ = std::shared_ptr<XSimpleMempool>(mempool);

    int thread_cnt = 5;
    const char *barex_thread_cnt = std::getenv("ACCL_THREAD_POOL_CNT");
    if (barex_thread_cnt) {
        int val = atoi(barex_thread_cnt);
        if (val > 0) {
            LOG(INFO) << "BarexTransport: set barex thread cnt " << val;
            thread_cnt = val;
        }
    } else {
        // Auto-scale: each device needs threads for CQ polling and WR posting.
        // With N devices sharing one threadpool that is at least
        // N * num_qp_per_ep * 2 threads before work starts to serialize.
        int active_dev_count = 0;
        for (auto &dev : devices) {
            if (std::find(hca_list.begin(), hca_list.end(), dev->GetName()) !=
                hca_list.end()) {
                active_dev_count++;
            }
        }
        int auto_cnt = active_dev_count * globalConfig().num_qp_per_ep * 2;
        if (auto_cnt > thread_cnt) {
            thread_cnt = auto_cnt;
            LOG(INFO) << "BarexTransport: auto-scaled thread pool to "
                      << thread_cnt << " (" << active_dev_count << " devices x "
                      << globalConfig().num_qp_per_ep << " qp x 2)";
        }
    }

    result = XThreadpool::NewInstance(server_threadpool, thread_cnt,
                                      "barex-server-threadpool");
    if (result != BAREX_SUCCESS) {
        LOG(ERROR) << "BarexTransport: Create Server XThreadpool failed";
        return ERR_INVALID_ARGUMENT;
    }
    server_threadpool_ = std::shared_ptr<XThreadpool>(server_threadpool);
    result = XThreadpool::NewInstance(client_threadpool, thread_cnt,
                                      "barex-client-threadpool");
    if (result != BAREX_SUCCESS) {
        LOG(ERROR) << "BarexTransport: Create Client XThreadpool failed";
        return ERR_INVALID_ARGUMENT;
    }
    client_threadpool_ = std::shared_ptr<XThreadpool>(client_threadpool);
    auto &config = globalConfig();
    for (auto &dev : devices) {
        if (std::find(hca_list.begin(), hca_list.end(), dev->GetName()) ==
            hca_list.end()) {
            LOG(WARNING) << "BarexTransport: device " << dev->GetName()
                         << " not found in hca_list, ignore ";
            continue;
        }
        ContextConfig server_config = XConfigUtil::DefaultContextConfig();
        XContext *raw_server_context = nullptr;
        result = XContext::NewInstance(raw_server_context, server_config,
                                       new EmptyCallback(), dev, mempool,
                                       server_threadpool);
        if (result != BAREX_SUCCESS) {
            local_topology_->disableDevice(dev->GetName());
            LOG(WARNING)
                << "BarexTransport: Create XContext failed, Disable device "
                << dev->GetName();
        } else {
            raw_server_context->Start();
            auto server_context = std::make_shared<BarexContext>(
                raw_server_context, barex_use_cpu_, barex_local_device_);
            server_context->setQpNum(config.num_qp_per_ep);
            server_context_list_.push_back(server_context);
        }
        ContextConfig client_config = XConfigUtil::DefaultContextConfig();
        XContext *raw_client_context = nullptr;
        result = XContext::NewInstance(raw_client_context, client_config,
                                       new EmptyCallback(), dev, mempool,
                                       client_threadpool);
        if (result != BAREX_SUCCESS) {
            local_topology_->disableDevice(dev->GetName());
            LOG(WARNING)
                << "BarexTransport: Create XContext failed, Disable device "
                << dev->GetName();
        } else {
            raw_client_context->Start();
            auto client_context = std::make_shared<BarexContext>(
                raw_client_context, barex_use_cpu_, barex_local_device_);
            client_context->setQpNum(config.num_qp_per_ep);
            client_context->setidx(
                static_cast<int>(client_context_list_.size()));
            client_context_list_.push_back(client_context);
        }
    }

    if (local_topology_->empty()) {
        LOG(ERROR) << "BarexTransport: No available RNIC";
        return ERR_DEVICE_NOT_FOUND;
    }
    return 0;
}

int BarexTransport::startHandshakeDaemon(std::string &local_server_name) {
    std::vector<XContext *> raw_server_contexts;
    std::vector<XContext *> raw_client_contexts;
    for (auto ctx : server_context_list_) {
        raw_server_contexts.emplace_back(ctx->getCtx());
    }
    for (auto ctx : client_context_list_) {
        raw_client_contexts.emplace_back(ctx->getCtx());
    }
    XListener *listener = nullptr;

#ifdef USE_BAREX
    int port = metadata_->localRpcMeta().barex_port;
    setLocalPort(port);
#endif
    BarexResult result = XListener::NewInstance(listener, 2, getLocalPort(),
                                                TIMER_3S, raw_server_contexts);
    if (result != BAREX_SUCCESS) {
        LOG(ERROR) << "BarexTransport: startHandshakeDaemon, create listener "
                      "failed, result "
                   << result;
        return ERR_INVALID_ARGUMENT;
    }
    // Own the listener from here on: if Listen() fails below, the shared_ptr
    // still releases it instead of leaking an unbound listener.
    listener_ = std::shared_ptr<XListener>(listener);
    // Hand the port over to the listener: the reservation taken when the port
    // was picked must be dropped before Listen() binds it.
    metadata_->closeTmpFd();
    constexpr int kListenRetry = 10;
    for (int i = 0; i < kListenRetry; i++) {
        result = listener->Listen();
        if (result == BAREX_SUCCESS) break;
        LOG(WARNING) << "BarexTransport: startHandshakeDaemon, Listen failed, "
                        "result "
                     << result << ", sleep 1s and retry " << i << "/"
                     << kListenRetry;
        sleep(1);
    }
    if (result != BAREX_SUCCESS) {
        LOG(ERROR)
            << "BarexTransport: startHandshakeDaemon, Listen failed, result "
            << result;
        return ERR_INVALID_ARGUMENT;
    }
    XConnector *connector = nullptr;
    result =
        XConnector::NewInstance(connector, 2, TIMER_3S, raw_client_contexts);
    if (result != BAREX_SUCCESS) {
        LOG(ERROR) << "BarexTransport: startHandshakeDaemon, create connector "
                      "failed, result "
                   << result;
        return ERR_INVALID_ARGUMENT;
    }
    connector_ = std::shared_ptr<XConnector>(connector);
    return metadata_->startHandshakeDaemon(
        std::bind(&BarexTransport::onSetupRdmaConnections, this,
                  std::placeholders::_1, std::placeholders::_2),
        metadata_->localRpcMeta().rpc_port, metadata_->localRpcMeta().sockfd);
}

// According to the request desc, offset and length information, find proper
// buffer_id and device_id as output.
// Return 0 if successful, ERR_ADDRESS_NOT_REGISTERED otherwise.
int BarexTransport::selectDevice(SegmentDesc *desc, uint64_t offset,
                                 size_t length, int &buffer_id, int &device_id,
                                 int retry_cnt) {
    return selectDevice(desc, offset, length, "", buffer_id, device_id,
                        retry_cnt);
}

int BarexTransport::selectDevice(SegmentDesc *desc, uint64_t offset,
                                 size_t length, std::string_view hint,
                                 int &buffer_id, int &device_id,
                                 int retry_cnt) {
    if (!desc) return ERR_ADDRESS_NOT_REGISTERED;
    int ret = 0;
    for (buffer_id = 0; buffer_id < (int)desc->buffers.size(); ++buffer_id) {
        auto &buffer_desc = desc->buffers[buffer_id];
        if (buffer_desc.addr > offset ||
            offset >= buffer_desc.addr + buffer_desc.length) {
            continue;
        } else {
            if (offset + length > buffer_desc.addr + buffer_desc.length) {
                // mr cross two buffers, need separate into two parts
                if (buffer_id + 1 < (int)desc->buffers.size()) {
                    auto &next_buffer_desc = desc->buffers[buffer_id + 1];
                    if (offset + length > next_buffer_desc.addr &&
                        offset + length <=
                            next_buffer_desc.addr + next_buffer_desc.length) {
                        ret = 1;
                    } else {
                        LOG(ERROR) << "selectDevice failed, 2 buffers in need "
                                      "but next buffer not fit,"
                                   << " offset " << offset << " length "
                                   << length << " buffer_id " << buffer_id
                                   << " buffer_desc.addr " << buffer_desc.addr
                                   << " buffer_desc.length "
                                   << buffer_desc.length << " buffer_id "
                                   << buffer_id + 1 << " next_buffer_desc.addr "
                                   << next_buffer_desc.addr
                                   << " next_buffer_desc.length "
                                   << next_buffer_desc.length;
                        return ERR_ADDRESS_NOT_REGISTERED;
                    }
                } else {
                    LOG(ERROR) << "selectDevice failed, last buffer overflow,"
                               << " offset " << offset << " length " << length
                               << " buffer_id " << buffer_id
                               << " buffer_desc.addr " << buffer_desc.addr
                               << " buffer_desc.length " << buffer_desc.length;
                    return ERR_ADDRESS_NOT_REGISTERED;
                }
            }
            // Resolve NUMA-aware location for segmented buffers
            std::string location = buffer_desc.name;
            SegmentsLocationInfo seg_info;
            if (parseSegmentsLocation(buffer_desc.name, seg_info)) {
                location = resolveSegmentsLocation(seg_info, buffer_desc.length,
                                                   offset - buffer_desc.addr);
            }
            device_id =
                hint.empty()
                    ? desc->topology.selectDevice(location, retry_cnt)
                    : desc->topology.selectDevice(location, hint, retry_cnt);
            if (device_id >= 0) return ret;
            device_id = hint.empty()
                            ? desc->topology.selectDevice(kWildcardLocation,
                                                          retry_cnt)
                            : desc->topology.selectDevice(kWildcardLocation,
                                                          hint, retry_cnt);
            if (device_id >= 0) return ret;
        }
    }

    return ERR_ADDRESS_NOT_REGISTERED;
}

int BarexTransport::selectDeviceByDichotomy(SegmentDesc *desc, uint64_t offset,
                                            size_t length,
                                            std::string_view hint,
                                            int &buffer_id, int &device_id,
                                            int &last_buffer_id,
                                            int &last_device_id, bool local,
                                            int retry_count) {
    if (!desc) return ERR_ADDRESS_NOT_REGISTERED;
    const auto &buffers = desc->buffers;

    // Fast path: check if offset falls in the last used buffer. The cached
    // device only answers requests without a nic_hint, which must be resolved
    // from the topology every time.
    if (hint.empty() && last_buffer_id >= 0 &&
        last_buffer_id < static_cast<int>(buffers.size())) {
        const auto &buffer_desc = buffers[last_buffer_id];
        if ((offset >= buffer_desc.addr) &&
            (offset + length <= buffer_desc.addr + buffer_desc.length)) {
            buffer_id = last_buffer_id;
            device_id = last_device_id;
            return 2;
        }
    }

    const int total_size = static_cast<int>(buffers.size());
    int ret = 0;
    int left = 0;
    int right = total_size - 1;

    while (left <= right) {
        int mid = (left + right) / 2;
        const auto &buffer_desc = buffers[mid];

        if (offset < buffer_desc.addr) {
            right = mid - 1;
        } else if (offset >= buffer_desc.addr + buffer_desc.length) {
            left = mid + 1;
        } else {
            buffer_id = mid;
            if (offset + length <= buffer_desc.addr + buffer_desc.length) {
                // Found within single buffer. A hinted lookup must not warm the
                // cache: the pair it would store belongs to another request's
                // NIC preference.
                if (hint.empty()) last_buffer_id = buffer_id;
            } else {
                // MR crosses two buffers, need to split into two parts
                if (buffer_id + 1 < total_size) {
                    auto &next_buffer_desc = buffers[buffer_id + 1];
                    if (offset + length > next_buffer_desc.addr &&
                        offset + length <=
                            next_buffer_desc.addr + next_buffer_desc.length) {
                        ret = 1;
                    } else {
                        LOG(ERROR)
                            << "selectDevice failed, 2 buffers in need but "
                               "next buffer not fit,"
                            << " offset " << offset << " length " << length
                            << " buffer_id " << buffer_id
                            << " buffer_desc.addr " << buffer_desc.addr
                            << " buffer_desc.length " << buffer_desc.length
                            << " next_buffer_desc.addr "
                            << next_buffer_desc.addr
                            << " next_buffer_desc.length "
                            << next_buffer_desc.length;
                        return ERR_ADDRESS_NOT_REGISTERED;
                    }
                } else {
                    LOG(ERROR) << "selectDevice failed, last buffer overflow,"
                               << " offset " << offset << " length " << length
                               << " buffer_id " << buffer_id
                               << " buffer_desc.addr " << buffer_desc.addr
                               << " buffer_desc.length " << buffer_desc.length;
                    return ERR_ADDRESS_NOT_REGISTERED;
                }
            }
            // For peer (non-local), skip device selection
            if (!local) return ret;
            int num_ctx = static_cast<int>(client_context_list_.size());
            // A device is only eligible when it is active AND this buffer has
            // its own MR there. A zero slot means the registration never
            // covered that NIC (see registerLocalMemoryBase); selecting it
            // would post an lkey from another protection domain.
            auto has_local_key = [&](int did) {
                return barex::deviceHasKey(buffer_desc.lkey, did);
            };
            // A single context is the only possible answer; skip the lookup,
            // but it still has to hold an MR for this buffer, otherwise the
            // submit path would post a key from another protection domain.
            if (num_ctx == 1) {
                if (!has_local_key(0)) return ERR_ADDRESS_NOT_REGISTERED;
                device_id = 0;
                last_device_id = 0;
                return ret;
            }

            // Resolve NUMA-aware location for segmented buffers
            std::string location = buffer_desc.name;
            SegmentsLocationInfo seg_info;
            if (parseSegmentsLocation(buffer_desc.name, seg_info)) {
                location = resolveSegmentsLocation(seg_info, buffer_desc.length,
                                                   offset - buffer_desc.addr);
            }
            // Walk the NUMA-ordered topology candidates instead of falling
            // back to a random device after one inactive hit, which would
            // silently pick a NIC far from the buffer.
            constexpr int kMaxTopoTries = 4;
            bool found_active = false;
            // A nic_hint only biases the initial placement: retries fall back
            // to the NUMA order, so a hint pointing at a dead NIC can never
            // pin the slice there. Resolve the name exactly, buffer location
            // first and then the global HCA set, like the RDMA transport: the
            // hint-taking selectDevice() overload would apply normal selection
            // immediately on a miss and make the wildcard attempt unreachable.
            if (retry_count == 0 && !hint.empty()) {
                int did = desc->topology.getDeviceIndex(location, hint);
                if (did < 0)
                    did = desc->topology.getDeviceIndex(kWildcardLocation,
                                                        hint);
                if (has_local_key(did) &&
                    client_context_list_[did]->active()) {
                    device_id = did;
                    found_active = true;
                }
            }
            for (int t = 0; t < kMaxTopoTries && !found_active; ++t) {
                int try_retry = retry_count + t;
                int did = desc->topology.selectDevice(location, try_retry);
                if (has_local_key(did) &&
                    client_context_list_[did]->active()) {
                    device_id = did;
                    last_device_id = device_id;
                    found_active = true;
                }
            }
            if (found_active) return ret;
            // Fallback: try wildcard location with multiple attempts
            for (int t = 0; t < kMaxTopoTries && !found_active; ++t) {
                int try_retry = retry_count + t;
                int did =
                    desc->topology.selectDevice(kWildcardLocation, try_retry);
                if (has_local_key(did) &&
                    client_context_list_[did]->active()) {
                    device_id = did;
                    last_device_id = device_id;
                    found_active = true;
                }
            }
            if (found_active) return ret;
            // Last resort: any active device that can actually reach this
            // buffer. GetRandomDevice() only knows the active set, so a random
            // pick may land on a NIC without an MR; scan for a usable one
            // instead of posting a key we do not have.
            device_id = GetRandomDevice();
            if (!has_local_key(device_id)) {
                device_id = -1;
                for (int did = 0; did < num_ctx; ++did) {
                    if (has_local_key(did) &&
                        client_context_list_[did]->active()) {
                        device_id = did;
                        break;
                    }
                }
            }
            if (device_id < 0) {
                // The address is registered but no active NIC holds an MR for
                // it. Fall out of the binary search instead of looping: the
                // match is unique, so no other buffer can answer.
                break;
            }
            last_device_id = device_id;
            return ret;
        }
    }

    if (local) {
        // Covers both "no buffer covers this range" and "the buffer is
        // registered but no active NIC holds an MR for it".
        LOG(WARNING) << "selectDeviceByDichotomy: no buffer with a usable "
                     << "device for offset=" << (void *)offset
                     << " length=" << length << ", " << buffers.size()
                     << " buffers";
    }
    return ERR_ADDRESS_NOT_REGISTERED;
}

std::string_view BarexTransport::nicHintName(int nic_hint) const {
    if (!local_topology_ || nic_hint < 0) return {};
    const auto &hca_list = local_topology_->getHcaList();
    if (static_cast<size_t>(nic_hint) >= hca_list.size()) {
        // Once per process: this runs on the submit path for every request.
        LOG_FIRST_N(WARNING, 1) << "BarexTransport: ignoring nic_hint "
                                 << nic_hint << ", only " << hca_list.size()
                                 << " local HCAs";
        return {};
    }
    return hca_list[static_cast<size_t>(nic_hint)];
}

int BarexTransport::GetRandomDevice() {
    // Lock-free read path: the device vector is never modified in place, the
    // writer swaps the pointer, so an acquire load is enough here.
    int count = active_devices_cnt_.load(std::memory_order_acquire);
    if (count <= 0) return 0;
    auto *devices = active_devices_ptr_.load(std::memory_order_acquire);
    if (!devices || devices->empty()) return 0;
    // thread_local RNG avoids data races on a shared std::mt19937
    thread_local std::mt19937 tl_rng(std::random_device{}());
    std::uniform_int_distribution<> dis(0, count - 1);
    int idx = dis(tl_rng);
    if (idx < static_cast<int>(devices->size())) return (*devices)[idx];
    return 0;
}
}  // namespace mooncake
