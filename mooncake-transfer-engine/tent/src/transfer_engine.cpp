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

#include "tent/transfer_engine.h"
#include "tent/common/config.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/runtime/topology.h"
#include "batch_submit.h"
#ifdef USE_CUDA
#include <cuda_runtime_api.h>
#endif
#include <glog/logging.h>

namespace mooncake {
namespace tent {

TransferEngine::TransferEngine() : TransferEngine(std::make_shared<Config>()) {}

TransferEngine::TransferEngine(const std::string config_path) {
    auto conf = std::make_shared<Config>();
    auto status = conf->loadFile(config_path);
    if (!status.ok()) {
        LOG(ERROR) << "Failed to read config file " << config_path << ": "
                   << status.ToString();
    }
    initialize(std::move(conf), status.ok());
}

TransferEngine::TransferEngine(std::shared_ptr<Config> conf) {
    initialize(std::move(conf), true);
}

void TransferEngine::initialize(std::shared_ptr<Config> config, bool loaded) {
    ConfigResolver resolver;
    impl_.reset(new TransferEngineImpl(std::move(config), loaded, resolver));
    if (!impl_->available()) return;
    batch_submit_executor_ =
        std::make_shared<BatchSubmitExecutor>(impl_->batch_submit_config_);
    const auto& settings = batch_submit_executor_->config();
    const auto& keys = TentConfigKeys::all();
    resolver.record(keys.batch_submit_threads, settings.threads);
    resolver.record(
        keys.batch_submit_min_descriptors,
        settings.threads ? json(settings.min_descriptors) : json(nullptr),
        "inactive");
    impl_->config_report_ = resolver.freezeReport();
}

Status TransferEngine::getConfigReportJson(std::string& out) const {
    return impl_->getConfigReportJson(out);
}

TransferEngine::~TransferEngine() {
    if (batch_submit_executor_) batch_submit_executor_->shutdown();
}

bool TransferEngine::supportsParallelBatchSubmit(SegmentID peer) const {
    return impl_->supportsParallelBatchSubmit(peer);
}

bool TransferEngine::isBatchSubmitEligible(size_t count) const {
    return impl_ && batch_submit_executor_ &&
           batch_submit_executor_->eligible(count);
}

struct TransferEngine::TentSubBatchAdapter {
    using Executor = BatchSubmitExecutor;
    TransferEngine& engine;
    const std::vector<Request>& requests;
    const Executor::Clock::time_point& deadline;
    BatchID sub_batch_id = 0;
    TransferEngineImpl::BoundedWait bounded_wait{};

    ~TentSubBatchAdapter() {
        if (allocated()) {
            try {
                release();
            } catch (...) {
                LOG(WARNING) << "Array batch cleanup threw";
            }
        }
    }
    bool allocated() const { return sub_batch_id != 0; }
    Executor::Result allocate() {
        sub_batch_id = engine.allocateBatch(requests.size());
        if (!sub_batch_id)
            return Executor::Result::Error("No free synchronous batch slot");
        if (engine.impl_->runtime_queue_config_.enabled &&
            deadline != Executor::Clock::time_point::max()) {
            bounded_wait.batch_id = sub_batch_id;
            bounded_wait.deadline = deadline;
            engine.impl_->linkBoundedWait(bounded_wait);
        }
        return Executor::Result::OK();
    }
    Executor::Result submit() {
        auto status = engine.submitTransfer(sub_batch_id, requests);
        return status.ok() ? Executor::Result::OK()
                           : Executor::Result::SubmitError(status.ToString());
    }
    SubBatchProgress poll() {
        TransferStatus overall{};
        auto status = engine.progressBatch(sub_batch_id, overall);
        if (!status.ok()) return {true, false, status.ToString(), false, true};
        return {overall.s != PENDING && overall.s != INITIAL,
                overall.s == COMPLETED,
                {},
                overall.s == FAILED || overall.s == TIMEOUT};
    }
    SubBatchProgress collect(std::span<uint8_t> output) {
        std::vector<TransferStatus> values;
        auto status = engine.getTransferStatus(sub_batch_id, values);
        if (!status.ok()) return {true, false, status.ToString(), false, true};
        if (values.size() != output.size())
            return {true, false,
                    "Native status count does not match descriptor count",
                    false, true};
        bool terminal = true, success = true, retryable = true, failed = false;
        for (size_t i = 0; i < values.size(); ++i) {
            auto state = values[i].s;
            output[i] = static_cast<uint8_t>(state);
            terminal &= state != PENDING && state != INITIAL;
            success &= state == COMPLETED;
            failed |= state == FAILED || state == TIMEOUT;
            retryable &=
                state == COMPLETED || state == FAILED || state == TIMEOUT;
        }
        return {terminal, success, {}, failed && retryable};
    }
    void complete(std::span<uint8_t> output) {
        std::fill(output.begin(), output.end(),
                  static_cast<uint8_t>(COMPLETED));
    }
    void wait(uint64_t count) { waitBeforeNextPoll(count); }
    void cancel() {
        auto status = engine.impl_->cancelBatch(sub_batch_id);
        if (!status.ok())
            VLOG(1) << "Synchronous batch cancellation: " << status.ToString();
    }
    Executor::Result release() {
        engine.impl_->unlinkBoundedWait(bounded_wait);
        const auto id = sub_batch_id;
        sub_batch_id = 0;
        auto status = engine.freeBatch(id);
        return status.ok() ? Executor::Result::OK()
                           : Executor::Result::Error(status.ToString());
    }
};

Status TransferEngine::runParentBatch(
    size_t count, const SubBatchRequestBuilder& builder,
    std::chrono::steady_clock::time_point deadline, std::span<uint8_t> states,
    BatchTransferInfo& info, BatchSubmitExecutor* executor) {
    using Executor = BatchSubmitExecutor;
    info = {};
    if (states.size() != count)
        return Status::InvalidArgument("Output status count differs" LOC_MARK);
    std::fill(states.begin(), states.end(), static_cast<uint8_t>(CANCELED));
    if (!count) return Status::OK();
    const size_t ranges =
        executor ? std::min(count, executor->config().threads) : 1;
#ifdef USE_CUDA
    int device = -1;
    if (executor && cudaGetDevice(&device) != cudaSuccess) {
        device = -1;
        (void)cudaGetLastError();
    }
#endif
    // Keep request storage alive until every accepted range has returned.
    std::vector<std::vector<Request>> storage(ranges);
    auto work = [&](Executor::Range range, Executor::ParentBatch& parent) {
#ifdef USE_CUDA
        if (device >= 0 && cudaSetDevice(device) != cudaSuccess)
            throw std::runtime_error("Could not bind batch CUDA device");
#endif
        auto& requests = storage[range.index];
        requests = builder(range.begin, range.end);
        if (requests.size() != range.end - range.begin)
            throw std::invalid_argument("Invalid sub-batch request count");
        TentSubBatchAdapter adapter{*this, requests, parent.deadline};
        return runSubBatch(adapter, parent, range);
    };
    Executor::Result result;
    if (executor) {
        result = executor->execute(count, deadline, work, states, &info);
    } else {
        Executor::ParentBatch parent{1, deadline, states, work};
        parent.run({0, 0, count});
        result = parent.summarize(info);
    }
    if (info.error_stage == BatchTransferStage::None) return Status::OK();
    return info.error_stage == BatchTransferStage::Allocate
               ? Status::TooManyRequests(result.error)
               : Status::InternalError(result.error);
}

std::optional<Status> TransferEngine::tryParallelBatchTransfer(
    SegmentID peer, size_t count, const SubBatchRequestBuilder& builder,
    std::chrono::steady_clock::time_point deadline, std::span<uint8_t> states,
    BatchTransferInfo* out_info) {
    BatchTransferInfo ignored;
    auto& info = out_info ? *out_info : ignored;
    info = {};
    if (!isBatchSubmitEligible(count)) return std::nullopt;
    if (!supportsParallelBatchSubmit(peer)) {
        VLOG(1) << "TENT parallel batch admission declined: peer=" << peer
                << " descriptors=" << count;
        return std::nullopt;
    }
    VLOG(1) << "TENT parallel batch admitted: peer=" << peer
            << " descriptors=" << count;
    return runParentBatch(count, builder, deadline, states, info,
                          batch_submit_executor_.get());
}

Status TransferEngine::transferSyncBatch(
    SegmentID, size_t count, const SubBatchRequestBuilder& builder,
    std::chrono::steady_clock::time_point deadline, std::span<uint8_t> states,
    BatchTransferInfo* out_info) {
    BatchTransferInfo ignored;
    return runParentBatch(count, builder, deadline, states,
                          out_info ? *out_info : ignored, nullptr);
}

Status TransferEngine::transferSyncArrays(
    std::span<const uint64_t> sources, std::span<const uint64_t> destinations,
    std::span<const uint64_t> lengths, SegmentID peer, Request::OpCode opcode,
    std::span<uint8_t> states, uint64_t timeout_ms) {
    using Executor = BatchSubmitExecutor;
    const auto count = sources.size();
    if (destinations.size() != count || lengths.size() != count ||
        states.size() != count)
        return Status::InvalidArgument("Array column lengths differ" LOC_MARK);
    if (!count) return Status::OK();
    const auto start = Executor::Clock::now();
    auto deadline = Executor::Clock::time_point::max();
    constexpr uint64_t kMaxTimeoutMs = 365ULL * 24 * 60 * 60 * 1000;
    if (timeout_ms && timeout_ms <= kMaxTimeoutMs) {
        auto duration = std::chrono::duration_cast<Executor::Clock::duration>(
            std::chrono::milliseconds(timeout_ms));
        if (start <= deadline - duration) deadline = start + duration;
    }
    auto builder = [&](size_t begin, size_t end) {
        std::vector<Request> requests(end - begin);
        for (size_t i = begin; i < end; ++i) {
            auto& request = requests[i - begin];
            request.opcode = opcode;
            request.source =
                reinterpret_cast<void*>(static_cast<uintptr_t>(sources[i]));
            request.target_id = peer;
            request.target_offset = destinations[i];
            request.length = static_cast<size_t>(lengths[i]);
        }
        return requests;
    };
    BatchTransferInfo info;
    std::optional<Status> result;
    if (isBatchSubmitEligible(count) &&
        independentTransferDestinations(
            opcode == Request::READ ? sources : destinations, lengths))
        result = tryParallelBatchTransfer(peer, count, builder, deadline,
                                          states, &info);
    if (!result)
        result =
            transferSyncBatch(peer, count, builder, deadline, states, &info);
    // INVALID is this binding's historical submit-error projection, not a
    // replacement for native states inside the shared attempt.
    if (!result->ok() && info.all_drained &&
        info.error_stage == BatchTransferStage::Submit) {
        std::fill(states.begin(), states.end(), static_cast<uint8_t>(INVALID));
        return Status::OK();
    }
    return *result;
}

bool TransferEngine::available() const { return impl_->available(); }

const std::string TransferEngine::getSegmentName() const {
    return impl_->getSegmentName();
}

const std::string TransferEngine::getRpcServerAddress() const {
    return impl_->getRpcServerAddress();
}

uint16_t TransferEngine::getRpcServerPort() const {
    return impl_->getRpcServerPort();
}

std::shared_ptr<Topology> TransferEngine::getLocalTopology() const {
    return impl_->getLocalTopology();
}

std::string TransferEngine::getLocalTopologyString() const {
    auto topo = impl_->getLocalTopology();
    return topo ? topo->toString() : "{}";
}

Status TransferEngine::exportLocalSegment(std::string& shared_handle) {
    return impl_->exportLocalSegment(shared_handle);
}

Status TransferEngine::importRemoteSegment(SegmentID& handle,
                                           const std::string& shared_handle) {
    return impl_->importRemoteSegment(handle, shared_handle);
}

Status TransferEngine::openSegment(SegmentID& handle,
                                   const std::string& segment_name) {
    return impl_->openSegment(handle, segment_name);
}

Status TransferEngine::closeSegment(SegmentID handle) {
    return impl_->closeSegment(handle);
}

Status TransferEngine::getSegmentInfo(SegmentID handle, SegmentInfo& info) {
    return impl_->getSegmentInfo(handle, info);
}

Status TransferEngine::allocateLocalMemory(void** addr, size_t size,
                                           Location location) {
    return impl_->allocateLocalMemory(addr, size, location);
}

Status TransferEngine::allocateLocalMemory(void** addr, size_t size,
                                           MemoryOptions& options) {
    return impl_->allocateLocalMemory(addr, size, options);
}

Status TransferEngine::freeLocalMemory(void* addr) {
    return impl_->freeLocalMemory(addr);
}

Status TransferEngine::mapRemoteMemory(SegmentID peer, void* gva, size_t size,
                                       TransportType type) {
    return impl_->mapRemoteMemory(peer, gva, size, type);
}

Status TransferEngine::unmapRemoteMemory(SegmentID peer, void* gva,
                                         TransportType type) {
    return impl_->unmapRemoteMemory(peer, gva, type);
}

bool TransferEngine::isStrictMnnvlEgm() const {
    return impl_->isStrictMnnvlEgm();
}

Status TransferEngine::getEgmNumaNodes(std::vector<int>& nodes, bool nearest) {
    return impl_->getEgmNumaNodes(nodes, nearest);
}

Status TransferEngine::getEgmGranularity(int node, size_t& granularity) {
    return impl_->getEgmGranularity(node, granularity);
}

bool TransferEngine::isMnnvlExported(void* addr, size_t size) const {
    return impl_->isMnnvlExported(addr, size);
}

Status TransferEngine::quiesce() { return impl_->quiesce(); }

Status TransferEngine::registerLocalMemory(void* addr, size_t size,
                                           Permission permission) {
    return impl_->registerLocalMemory({addr}, {size}, permission);
}

Status TransferEngine::registerLocalMemory(void* addr, size_t size,
                                           MemoryOptions& options) {
    return impl_->registerLocalMemory({addr}, {size}, options);
}

Status TransferEngine::registerLocalMemory(std::vector<void*> addr_list,
                                           std::vector<size_t> size_list,
                                           Permission permission) {
    return impl_->registerLocalMemory(addr_list, size_list, permission);
}

Status TransferEngine::registerLocalMemory(std::vector<void*> addr_list,
                                           std::vector<size_t> size_list,
                                           MemoryOptions& options) {
    return impl_->registerLocalMemory(addr_list, size_list, options);
}

Status TransferEngine::unregisterLocalMemory(void* addr, size_t size) {
    if (size == 0)
        return impl_->unregisterLocalMemory({addr});
    else
        return impl_->unregisterLocalMemory({addr}, {size});
}

Status TransferEngine::unregisterLocalMemory(std::vector<void*> addr_list,
                                             std::vector<size_t> size_list) {
    return impl_->unregisterLocalMemory(addr_list, size_list);
}

BatchID TransferEngine::allocateBatch(size_t batch_size) {
    return impl_->allocateBatch(batch_size);
}

Status TransferEngine::freeBatch(BatchID batch_id) {
    return impl_->freeBatch(batch_id);
}

Status TransferEngine::submitTransfer(
    BatchID batch_id, const std::vector<Request>& request_list) {
    return impl_->submitTransfer(batch_id, request_list);
}

Status TransferEngine::submitTransferRequiringPostSubmitCancellation(
    BatchID batch_id, const std::vector<Request>& request_list) {
    return impl_->submitTransferRequiringPostSubmitCancellation(batch_id,
                                                                request_list);
}

Status TransferEngine::submitTransfer(BatchID batch_id,
                                      const std::vector<Request>& request_list,
                                      const Notification& notifi) {
    return impl_->submitTransfer(batch_id, request_list, notifi);
}

Status TransferEngine::cancelTransfer(BatchID batch_id, size_t task_id) {
    return impl_->cancelTransfer(batch_id, task_id);
}

Status TransferEngine::sendNotification(SegmentID target_id,
                                        const Notification& notifi) {
    return impl_->sendNotification(target_id, notifi);
}

Status TransferEngine::receiveNotification(
    std::vector<Notification>& notifi_list) {
    return impl_->receiveNotification(notifi_list);
}

Status TransferEngine::probePeerAliveByID(SegmentID target_id) {
    return impl_->probePeerAliveByID(target_id);
}

Status TransferEngine::getTransferStatus(BatchID batch_id, size_t task_id,
                                         TransferStatus& task_status) {
    return impl_->getTransferStatus(batch_id, task_id, task_status);
}

Status TransferEngine::getTransferStatus(
    BatchID batch_id, std::vector<TransferStatus>& status_list) {
    return impl_->getTransferStatus(batch_id, status_list);
}

Status TransferEngine::getTransferStatus(BatchID batch_id,
                                         TransferStatus& overall_status) {
    return impl_->getTransferStatus(batch_id, overall_status);
}

Status TransferEngine::waitTransfer(BatchID batch_id,
                                    std::vector<TransferStatus>* status_list,
                                    uint64_t timeout_ms) {
    return impl_->waitTransfer(batch_id, status_list, timeout_ms);
}

Status TransferEngine::waitBatchOnStream(BatchID batch_id, void* stream) {
    return impl_->waitBatchOnStream(batch_id, stream);
}

Status TransferEngine::progressBatch(BatchID batch_id,
                                     TransferStatus& overall_status) {
    return impl_->progressBatch(batch_id, overall_status);
}

Status TransferEngine::getNicLoadStats(std::vector<NicLoadStats>& stats) const {
    return impl_->getNicLoadStats(stats);
}

}  // namespace tent
}  // namespace mooncake
