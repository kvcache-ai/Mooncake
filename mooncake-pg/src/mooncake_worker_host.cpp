// mooncake_worker_host.cpp — Host-side code for PG collectives.
// Compiled by g++ for both CUDA and MUSA builds. Uses kernel launch wrappers
// from mooncake_worker_kernels.cuh instead of <<<>>> syntax.

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <thread>
#include <utility>

#include <glog/logging.h>
#include <mooncake_worker.cuh>
#include <mooncake_worker_kernels.cuh>

#include "collective_peer_mappings.h"
#include "error_types.h"

namespace mooncake {
namespace {

#if defined(USE_CUDA)
// Prepares the copies of this rank's pieces of one staged chunk into the
// receive buffers of the local rank and of mapped same-host peers. Returns the
// in-group ranks they cover; the host worker sends the remaining pieces
// through Transfer Engine.
uint64_t preparePeerCopies(OpType op, int64_t root,
                           const TransferGroupMeta& meta,
                           const CollectivePeerTable& peers, int bufferOffset,
                           size_t chunkBytes, PeerCopyParams& params) {
    if (collectiveSkipsData(op, meta.rank, root)) return 0;

    params.src = reinterpret_cast<const char*>(
        meta.segmentInfos[meta.rank].send_buffer[bufferOffset]);
    params.bytes = chunkBytes;
    params.replacedAt = peers.replacedAt;
    params.tableVersion = peers.version;
    const uint64_t target_offset =
        collectiveTargetOffset(op, meta.rank, chunkBytes);
    uint64_t covered_ranks = 0;
    for (int peer = 0; peer < meta.maxGroupSize; ++peer) {
        if (!meta.activeRanks[peer] || !collectiveSendsTo(op, peer, root)) {
            continue;
        }
        auto* recv_buffer =
            static_cast<char*>(peers.recvBuffers[peer][bufferOffset]);
        if (!recv_buffer) continue;
        const uint32_t target = params.numTargets++;
        params.dst[target] = recv_buffer + target_offset;
        params.srcOffset[target] = collectiveSourceOffset(op, peer, chunkBytes);
        params.peer[target] = static_cast<uint8_t>(peer);
        if (peer != meta.rank) params.remoteTargets |= uint64_t{1} << target;
        covered_ranks |= uint64_t{1} << peer;
    }
    return covered_ranks;
}

bool launchPeerCopies(const PeerCopyParams& params, cudaStream_t stream) {
    const auto error = launchPeerCopyKernel(params, stream);
    if (error == cudaSuccess) return true;
    // Transfer Engine sends the pieces instead, so the failed launch is not
    // left to the caller's next CUDA call.
    (void)cudaGetLastError();
    LOG(ERROR) << "[PG] Peer-copy launch failed (" << cudaGetErrorString(error)
               << "); the chunk goes through Transfer Engine";
    return false;
}
#endif

}  // namespace

void launchReduceKernel(void* dst, DataType dataType, size_t pos,
                        size_t realSize, void* src, size_t numRanks,
                        ReduceOp op, bool* activeRanks, cudaStream_t stream) {
    PG_ASSERT(op == ReduceOp::Sum || op == ReduceOp::Min ||
                  op == ReduceOp::Max || op == ReduceOp::Product,
              "Only support SUM/MIN/MAX/PRODUCT for reduction.");
    auto ptr = (char*)dst + pos;
    size_t num = realSize / elementSize(dataType);

    switch (dataType) {
        case DataType::Uint8:
            launchReduceKernel_uint8((uint8_t*)ptr, (uint8_t*)src, num,
                                     numRanks, (int)op, activeRanks, stream);
            break;
        case DataType::Int8:
            launchReduceKernel_int8((int8_t*)ptr, (int8_t*)src, num, numRanks,
                                    (int)op, activeRanks, stream);
            break;
        case DataType::Int16:
            launchReduceKernel_int16((int16_t*)ptr, (int16_t*)src, num,
                                     numRanks, (int)op, activeRanks, stream);
            break;
        case DataType::Int32:
            launchReduceKernel_int32((int*)ptr, (int*)src, num, numRanks,
                                     (int)op, activeRanks, stream);
            break;
        case DataType::Int64:
            launchReduceKernel_int64((int64_t*)ptr, (int64_t*)src, num,
                                     numRanks, (int)op, activeRanks, stream);
            break;
        case DataType::Float32:
            launchReduceKernel_float((float*)ptr, (float*)src, num, numRanks,
                                     (int)op, activeRanks, stream);
            break;
        case DataType::Float64:
            launchReduceKernel_double((double*)ptr, (double*)src, num, numRanks,
                                      (int)op, activeRanks, stream);
            break;
        case DataType::Bool:
            launchReduceKernel_bool((bool*)ptr, (bool*)src, num, numRanks,
                                    (int)op, activeRanks, stream);
            break;
        case DataType::Float16:
            launchReduceKernel_fp16(ptr, src, num, numRanks, (int)op,
                                    activeRanks, stream);
            break;
        case DataType::Bfloat16:
            launchReduceKernel_bf16(ptr, src, num, numRanks, (int)op,
                                    activeRanks, stream);
            break;
        default:
            PG_ASSERT(false, "Unsupported reduce dtype: ", (int)dataType);
    }
}

template <typename T>
T applyReduceOp(const T& a, const T& b, ReduceOp op) {
    switch (op) {
        case ReduceOp::Sum:
            return a + b;
        case ReduceOp::Product:
            return a * b;
        case ReduceOp::Min:
            return std::min(a, b);
        case ReduceOp::Max:
            return std::max(a, b);
        default:
            detail::throwPGAssertFailure("Unsupported reduce op: ", (int)op);
    }
}

template <typename T>
void reduceCpu(T* dst, const T* src, size_t numElements, size_t numRanks,
               ReduceOp op, bool* activeRanks) {
    for (size_t i = 0; i < numElements; ++i) {
        bool valid = false;
        T acc{};
        for (size_t rank = 0; rank < numRanks; ++rank) {
            if (activeRanks[rank]) {
                if (!valid) {
                    acc = src[i + rank * numElements];
                    valid = true;
                } else {
                    acc = applyReduceOp(acc, src[i + rank * numElements], op);
                }
            }
        }
        dst[i] = acc;
    }
}

void launchReduceCpu(void* dst, DataType dataType, size_t pos, size_t realSize,
                     void* src, size_t numRanks, ReduceOp op,
                     bool* activeRanks) {
    auto ptr = (char*)dst + pos;
    size_t num = realSize / elementSize(dataType);

    switch (dataType) {
        case DataType::Uint8:
            reduceCpu((uint8_t*)ptr, (uint8_t*)src, num, numRanks, op,
                      activeRanks);
            break;
        case DataType::Int8:
            reduceCpu((int8_t*)ptr, (int8_t*)src, num, numRanks, op,
                      activeRanks);
            break;
        case DataType::Int16:
            reduceCpu((int16_t*)ptr, (int16_t*)src, num, numRanks, op,
                      activeRanks);
            break;
        case DataType::Int32:
            reduceCpu((int*)ptr, (int*)src, num, numRanks, op, activeRanks);
            break;
        case DataType::Int64:
            reduceCpu((int64_t*)ptr, (int64_t*)src, num, numRanks, op,
                      activeRanks);
            break;
        case DataType::Float32:
            reduceCpu((float*)ptr, (float*)src, num, numRanks, op, activeRanks);
            break;
        case DataType::Float64:
            reduceCpu((double*)ptr, (double*)src, num, numRanks, op,
                      activeRanks);
            break;
        case DataType::Bool:
            reduceCpu((bool*)ptr, (bool*)src, num, numRanks, op, activeRanks);
            break;
        default:
            PG_ASSERT(false, "Unsupported reduce dtype: ", (int)dataType);
    }
}

MooncakeWorker::MooncakeWorker(int cuda_device_index)
    : cuda_device_index_(cuda_device_index) {
    int deviceCount = 0;
    cudaError_t err = cudaGetDeviceCount(&deviceCount);
    if (!err && deviceCount > 0) {
        cudaHostAlloc(&tasks_, kNumTasks_ * sizeof(Task), cudaHostAllocMapped);
        cudaHostGetDevicePointer(&tasks_device_, tasks_, 0);
    } else {
        tasks_ = new Task[kNumTasks_];
    }

    if (cuda_device_index_ >= 0) {
        for (size_t i = 0; i < kNumCudaTasks_; ++i) {
            auto stream_result =
                GpuStream::createNonBlocking(cuda_device_index_);
            PG_ASSERT(stream_result.has_value(),
                      "create CUDA worker enqueue stream failed: ",
                      stream_result.error().message);
            enqueue_streams_[i].emplace(std::move(stream_result).value());

            auto entry_event_result = GpuEvent::create(cuda_device_index_);
            PG_ASSERT(entry_event_result.has_value(),
                      "create CUDA worker entry event failed: ",
                      entry_event_result.error().message);
            entry_events_[i].emplace(std::move(entry_event_result).value());

            auto return_event_result = GpuEvent::create(cuda_device_index_);
            PG_ASSERT(return_event_result.has_value(),
                      "create CUDA worker return event failed: ",
                      return_event_result.error().message);
            return_events_[i].emplace(std::move(return_event_result).value());
        }
    }

    for (size_t i = 0; i < kNumTasks_; ++i) {
        tasks_[i].active = false;
        tasks_[i].activeRanksMirrorRequestGeneration = 0;
        tasks_[i].activeRanksMirrorAppliedGeneration = 0;
        tasks_[i].submitSequence = 0;
        tasks_[i].failedRanksHint = nullptr;
        tasks_[i].resetFailedRanksHint = false;
        tasks_[i].peerCopyMask = 0;
        tasks_[i].peerTableVersion = 0;
        tasks_[i].peerCopyAllowed = 0;
        tasks_[i].peerCopyPhase = kPeerCopyPending;
        submitted_task_sequence_[i].store(0, std::memory_order_relaxed);
    }
}

MooncakeWorker::~MooncakeWorker() {
    running_ = false;
    if (worker_thread_.joinable()) {
        worker_thread_.join();
    }
}

std::unique_ptr<WorkCompletion> MooncakeWorker::putTaskCpu(
    OpType opType, size_t tensorSize, int64_t broadcastRoot,
    const std::shared_ptr<TransferGroupMeta>& meta, int32_t* failed_ranks_hint,
    const std::function<void(void* dst, size_t pos, size_t realSize)>&
        copyToSendBuffer,
    const std::function<void(void* src, size_t pos, size_t realSize)>&
        copyFromRecvBuffer) {
    PG_ASSERT(failed_ranks_hint, "failed-ranks hint is null");
    size_t chunkSize = (kBufferSize / meta->maxGroupSize) & ~(size_t)255;
    auto completion = std::make_shared<std::promise<void>>();
    auto future = completion->get_future().share();
    auto result = std::make_unique<WorkCompletion>(std::move(future));

    struct IterState {
        size_t currentPos = 0;
    };
    auto state = std::make_shared<IterState>();

    auto processNextChunk = std::make_shared<std::function<void()>>();
    std::weak_ptr<std::function<void()>> weakProcessNextChunk =
        processNextChunk;

    *processNextChunk = [this, weakProcessNextChunk, state, opType, tensorSize,
                         chunkSize, broadcastRoot, meta, copyToSendBuffer,
                         copyFromRecvBuffer, completion, failed_ranks_hint]() {
        auto processNextChunk = weakProcessNextChunk.lock();

        if (state->currentPos >= tensorSize) {
            completion->set_value();
            return;
        }

        int taskId = cpuTaskCount % 2;
        PG_ASSERT(!tasks_[taskId].active,
                  "collective CPU task slot is still active");
        size_t realSize = std::min(chunkSize, tensorSize - state->currentPos);
        int bufferOffset = meta->taskCount % 2;
        tasks_[taskId].opType = (int)opType;
        tasks_[taskId].dataSize = realSize;
        tasks_[taskId].broadcastRoot = broadcastRoot;
        tasks_[taskId].bufferOffset = bufferOffset;
        tasks_[taskId].submitSequence = 0;
        tasks_[taskId].failedRanksHint = failed_ranks_hint;
        tasks_[taskId].resetFailedRanksHint = state->currentPos == 0;
        tasks_[taskId].peerCopyMask = 0;
        tasks_[taskId].peerTableVersion = 0;
        tasks_[taskId].transferGroupMeta = meta.get();
        copyToSendBuffer(
            (void*)meta->segmentInfos[meta->rank].send_buffer[bufferOffset],
            state->currentPos, realSize);

        hasCallback_[taskId] = true;

        callbacks_[taskId] = [processNextChunk, state, meta, copyFromRecvBuffer,
                              bufferOffset, realSize, completion]() {
            copyFromRecvBuffer(
                (void*)meta->segmentInfos[meta->rank].recv_buffer[bufferOffset],
                state->currentPos, realSize);
            std::atomic_ref<uint32_t>(meta->halfReads[bufferOffset])
                .fetch_add(1, std::memory_order_release);

            state->currentPos += realSize;

            (*processNextChunk)();
        };

        tasks_[taskId].active = true;
        ++cpuTaskCount;
        ++meta->taskCount;
    };

    (*processNextChunk)();

    return result;
}

void MooncakeWorker::putTaskCuda(
    OpType opType, size_t tensorSize, int64_t broadcastRoot,
    const std::shared_ptr<TransferGroupMeta>& meta, cudaStream_t issueStream,
    int32_t* failed_ranks_hint,
    const std::function<void(void* dst, size_t pos, size_t realSize,
                             cudaStream_t)>& copyToSendBuffer,
    const std::function<void(void* src, size_t pos, size_t realSize,
                             cudaStream_t)>& copyFromRecvBuffer,
    char* allGatherOutput) {
    size_t chunkSize = (kBufferSize / meta->maxGroupSize) & ~(size_t)255;

    auto guard_result = GpuDeviceGuard::create(cuda_device_index_);
    PG_ASSERT(guard_result.has_value(), "select CUDA worker device failed: ",
              guard_result.error().message);
    auto device_guard = std::move(guard_result).value();
    const auto issue_stream =
        GpuStream::borrow(issueStream, cuda_device_index_);
    const size_t cudaTaskSlot = cudaOpCount % kNumCudaTasks_;
    const size_t taskId = kCudaTaskOffset_ + cudaTaskSlot;
    const auto& enq_stream = enqueue_streams_[cudaTaskSlot].value();
    ++cudaOpCount;

    const auto issue_capture = issue_stream.captureStatus();
    PG_ASSERT(issue_capture.has_value(),
              "query CUDA worker issue stream capture status failed: ",
              issue_capture.error().message);
    const auto enq_capture = enq_stream.captureStatus();
    PG_ASSERT(enq_capture.has_value(),
              "query CUDA worker enqueue stream capture status failed: ",
              enq_capture.error().message);
    const bool is_capturing =
        issue_capture.value() != cudaStreamCaptureStatusNone ||
        enq_capture.value() != cudaStreamCaptureStatusNone;

    // Resolve the peer copies once so that every chunk of this collective
    // uses the same mappings.
    CollectivePeerTable peers;
    if (meta->peerMappings) meta->peerMappings->resolve(is_capturing, peers);

    auto select_event = [&](std::optional<GpuEvent>& pooled,
                            std::optional<GpuEvent>& capture_scratch,
                            int device_index, const char* role) -> GpuEvent& {
        if (!is_capturing) {
            return pooled.value();
        }
        auto event_result = GpuEvent::create(device_index);
        PG_ASSERT(event_result.has_value(), "create CUDA worker ", role,
                  " event failed: ", event_result.error().message);
        capture_scratch.emplace(std::move(event_result).value());
        return *capture_scratch;
    };

    std::optional<GpuEvent> capture_entry_event;
    GpuEvent& entry_event =
        select_event(entry_events_[cudaTaskSlot], capture_entry_event,
                     issue_stream.deviceIndex(), "entry");
    PG_ASSERT_OK(entry_event.record(issue_stream));
    PG_ASSERT_OK(enq_stream.waitEvent(entry_event));

    uint64_t last_task_sequence = 0;

    // Keep every chunk of one collective on the same task slot and enqueue
    // stream. The next collective rotates to the other CUDA task slot.
    for (size_t pos = 0; pos < tensorSize; pos += chunkSize) {
        size_t realSize = std::min(tensorSize, pos + chunkSize) - pos;
        int bufferOffset = meta->taskCount % 2;

        const uint64_t taskSequence =
            next_cuda_task_sequence_.fetch_add(1, std::memory_order_relaxed);
        last_task_sequence = taskSequence;
        copyToSendBuffer(
            (void*)meta->segmentInfos[meta->rank].send_buffer[bufferOffset],
            pos, realSize, enq_stream.get());

        // The host worker signals the ranks that peer copies store into without
        // moving their data. A peer may still be reading the half's last run,
        // so copies that include peers are held behind the enqueue kernel until
        // the worker has checked their read counts (AWAITING_READERS); a copy
        // of the local piece alone goes first.
        uint64_t peer_copy_mask = 0;
        bool holds_peer_copies = false;
#if defined(USE_CUDA)
        PeerCopyParams copies;
        if (peers.replacedAt) {
            peer_copy_mask =
                preparePeerCopies(opType, broadcastRoot, *meta, peers,
                                  bufferOffset, realSize, copies);
            holds_peer_copies = copies.remoteTargets != 0;
            if (peer_copy_mask != 0 && !holds_peer_copies &&
                !launchPeerCopies(copies, enq_stream.get())) {
                peer_copy_mask = 0;
            }
        }
#endif

        hasCallback_[taskId] = false;

        launchEnqueueTaskKernel(
            (int)opType, realSize, broadcastRoot, bufferOffset, taskSequence,
            failed_ranks_hint, pos == 0, peer_copy_mask, peers.version,
            holds_peer_copies, meta.get(), meta->activeRanksDevice,
            meta->activeRanksMirrorDevice, meta->maxGroupSize, tasks_device_,
            taskId, enq_stream.get());
        bool local_enqueued = false;
#if defined(USE_CUDA)
        if (holds_peer_copies) {
            copies.allowed = &tasks_device_[taskId].peerCopyAllowed;
            // preparePeerCopies visits active slots in rank order. With both
            // targets present, the local target is unconditional. Only the
            // remote target needs the worker's permission and version check.
            bool direct = allGatherOutput && !is_capturing &&
                          tensorSize > chunkSize &&
                          opType == OpType::AllGather &&
                          meta->maxGroupSize == 2 && copies.numTargets == 2;
            if (direct) {
                auto* local = allGatherOutput + meta->rank * tensorSize + pos;
                // Preserve the widest access the staged piece allows, up to
                // int4. realSize is nonzero; its low bit gives its alignment.
                const size_t width = std::min<size_t>(16, realSize & -realSize);
                direct =
                    (reinterpret_cast<uintptr_t>(local) & (width - 1)) == 0;
                if (direct) copies.dst[meta->rank] = local;
            }
            const bool launched = launchPeerCopies(copies, enq_stream.get());
            local_enqueued = direct && launched;
            launchPeerCopyStoredKernel(launched, meta->activeRanksDevice,
                                       meta->activeRanksMirrorDevice,
                                       meta->maxGroupSize, tasks_device_,
                                       taskId, enq_stream.get());
        }
#endif
        auto* recv = reinterpret_cast<char*>(
            meta->segmentInfos[meta->rank].recv_buffer[bufferOffset]);
        if (local_enqueued) {
            // The staged tail uses the chunk size as its pitch, whereas the
            // final output always uses the full per-rank size.
            const int other = 1 - meta->rank;
            if (meta->activeRanks[other]) {
                PG_ASSERT_CUDA(cudaMemcpyAsync(
                    allGatherOutput + other * tensorSize + pos,
                    recv + other * realSize, realSize, cudaMemcpyDeviceToDevice,
                    enq_stream.get()));
            }
        } else {
            // A failed launch sends both pieces through Transfer Engine.
            copyFromRecvBuffer(recv, pos, realSize, enq_stream.get());
        }
        launchReadDoneKernel(meta->halfReadsDevice + bufferOffset,
                             enq_stream.get());

        ++meta->taskCount;
    }

    // Each CUDA task slot is paired with a dedicated enqueue stream. All chunks
    // of one collective stay on that pair, and reusing the same slot is
    // serialized by the stream. In eager mode, finish each chunk's host-worker
    // submission step before installing the completion wait on issue_stream
    // below. Captured enqueue kernels have not run yet, so capture skips this
    // gate. The submission step includes waiting for the targets to read the
    // half (AWAITING_READERS), so when a chunk reuses a half whose last run a
    // target has not read yet, the caller waits here for that read too.
    if (!is_capturing && last_task_sequence != 0) {
        waitUntilTasksSubmitted(taskId, last_task_sequence);
    }

    std::optional<GpuEvent> capture_return_event;
    GpuEvent& return_event =
        select_event(return_events_[cudaTaskSlot], capture_return_event,
                     enq_stream.deviceIndex(), "return");
    PG_ASSERT_OK(return_event.record(enq_stream));
    const auto caller_waits = issue_stream.waitEvent(return_event);
#if defined(USE_XPU)
    // On XPU, the work queued behind the last chunk's gate is submitted only
    // when the gate returns, and can fail then. The return event would then
    // not hold the caller's stream back, or never complete, and release builds
    // do not check these results, so the device library checks the collective.
    checkEnqueueEndEvent(enq_stream.get(), return_event.get(),
                         caller_waits.has_value());
#endif
    PG_ASSERT_OK(caller_waits);
}

}  // namespace mooncake
