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

#include "tent/transport/barex/barex_transport.h"

#include <glog/logging.h>

#include <span>
#include <utility>

#include "barex_context.h"
#include "tent/transport/barex/barex_task.h"

namespace mooncake::tent {
namespace {
namespace bx = accl::barex;

struct Completion {
    Completion(Request::OpCode opcode, const Transport::SubBatch& batch,
               std::shared_ptr<BarexContext::Registration> pin)
        : task(opcode, batch.progress_batch_id, batch.notify_progress,
               pin->progress),
          local(std::move(pin)) {}

    barex::Task task;
    std::shared_ptr<BarexContext::Registration> local;

    void finish(bool success, bool accepted) {
        local.reset();
        task.finish(success, accepted);
    }
};

struct Batch final : Transport::SubBatch {
    struct Entry {
        std::shared_ptr<Completion> completion;
        size_t length;
    };
    std::vector<Entry> tasks;
    size_t limit;
    size_t size() const override { return tasks.size(); }
};

struct Operation {
    std::shared_ptr<BarexContext::Payload> payload =
        std::make_shared<BarexContext::Payload>();
    BarexContext::Route route;

    void post(std::span<const Request> requests, Batch& batch) {
        const auto opcode = requests.front().opcode;
        // The SDK may copy the callback. All copies must release the same DMA
        // pin before a waiter sees completion and unregisters the buffer.
        auto completion =
            std::make_shared<Completion>(opcode, batch, std::move(route.local));
        // An accepted chain can fail after posting a prefix. Share its
        // outcome, including the no-replay decision, across every member.
        for (const auto& req : requests)
            batch.tasks.push_back({completion, req.length});
        auto done = [completion](bx::Status status) {
            completion->finish(status.IsOk(), true);
        };
        bx::BarexResult result;
        if (payload->size() == 1) {
            // A single span needs no SDK batch bookkeeping. Keep the
            // registration's MR map and narrow only this copy of the view.
            const auto& item = payload->front();
            const auto& reg = *completion->local;
            auto mem =
                reg.regions[(item.sg.addr - reg.base) / barex::kChunkBytes];
            mem.buf = reinterpret_cast<char*>(item.sg.addr);
            mem.buf_len = item.sg.length;
            result = opcode == Request::WRITE
                         ? route.channel->WriteSingle(
                               std::move(mem), item.r_addr, item.r_key, false,
                               0, std::move(done), true)
                         : route.channel->ReadSingle(std::move(mem),
                                                     item.r_addr, item.r_key,
                                                     std::move(done), true);
        } else {
            result = opcode == Request::WRITE
                         ? route.channel->WriteBatch(std::move(payload),
                                                     std::move(done), true)
                         : route.channel->ReadBatch(std::move(payload),
                                                    std::move(done), true);
        }
        if (result != bx::BAREX_SUCCESS) {
            // A synchronously rejected post never runs the callback.
            completion->finish(false, false);
            LOG_EVERY_N(WARNING, 100) << "BareX post rejected: " << result;
        }
    }
};
}  // namespace

BarexTransport::BarexTransport() = default;
BarexTransport::~BarexTransport() = default;

Status BarexTransport::install(std::string&,
                               std::shared_ptr<ControlService> metadata,
                               std::shared_ptr<Topology>,
                               std::shared_ptr<Config> conf) {
    if (!conf || !metadata || context_)
        return Status::InvalidArgument("Invalid BareX installation");
    auto context = std::make_unique<BarexContext>();
    CHECK_STATUS(context->start(*conf, std::move(metadata)));
    context_ = std::move(context);
    caps.dram_to_dram = caps.dram_to_gpu = true;
#ifdef USE_CUDA
    caps.gpu_to_dram = caps.gpu_to_gpu = true;
#endif
    return Status::OK();
}

Status BarexTransport::uninstall() {
    auto status = quiesce();
    context_.reset();
    return status;
}

Status BarexTransport::quiesce() {
    return context_ ? context_->quiesce() : Status::OK();
}

Status BarexTransport::allocateSubBatch(SubBatchRef& out, size_t limit) {
    auto batch = std::make_unique<Batch>();
    batch->limit = limit;
    batch->tasks.reserve(limit);
    out = batch.release();
    return Status::OK();
}

Status BarexTransport::freeSubBatch(SubBatchRef& ref) {
    std::unique_ptr<SubBatch> owner(std::exchange(ref, nullptr));
    return Status::OK();
}

Status BarexTransport::submitTransferTasks(
    SubBatchRef ref, const std::vector<Request>& requests) {
    auto* batch = dynamic_cast<Batch*>(ref);
    if (!context_ || !batch || requests.size() > batch->limit - batch->size())
        return Status::InvalidArgument("Invalid BareX batch");
    BarexContext::Submission guard(*context_);
    if (!guard) return Status::InvalidArgument("BareX stopped");

    // A submission error can cause the engine to retry the entire group.
    // Resolve all keys and channels before posting the first operation.
    if (requests.empty()) return Status::OK();
    std::span<const Request> remaining(requests);
    Operation first;
    CHECK_STATUS(
        context_->resolve(remaining, *first.payload, first.route, nullptr));
    if (first.route.count == requests.size()) {
        if (first.route.secondary) {
            const auto half = remaining.size() / 2;
            Operation second;
            second.route.local = first.route.local;
            second.route.channel = std::move(first.route.secondary);
            auto& data = *first.payload;
            second.payload->assign(data.begin() + half, data.end());
            data.resize(half);
            first.post(remaining.first(half), *batch);
            second.post(remaining.subspan(half), *batch);
        } else {
            first.post(remaining, *batch);
        }
        return Status::OK();
    }

    std::vector<Operation> operations;
    operations.push_back(std::move(first));
    size_t offset = operations.front().route.count;
    while (offset < requests.size()) {
        Operation next;
        CHECK_STATUS(context_->resolve(remaining.subspan(offset), *next.payload,
                                       next.route, &operations.back().route));
        offset += next.route.count;
        operations.push_back(std::move(next));
    }
    for (auto& op : operations) {
        op.post(remaining.first(op.route.count), *batch);
        remaining = remaining.subspan(op.route.count);
    }
    return Status::OK();
}

Status BarexTransport::getTransferStatus(SubBatchRef ref, int index,
                                         TransferStatus& status) {
    auto* batch = dynamic_cast<Batch*>(ref);
    if (!batch || index < 0 || static_cast<size_t>(index) >= batch->size())
        return Status::InvalidArgument("Invalid BareX task");
    const auto& entry = batch->tasks[index];
    if (entry.completion->task.poll(entry.length, status) ==
        barex::Task::Outcome::UncertainWrite)
        return Status::RpcServiceError("BareX WRITE may have reached peer");
    return Status::OK();
}

Status BarexTransport::addMemoryBuffer(BufferDesc& desc,
                                       const MemoryOptions& opts) {
    if (!context_) return Status::InvalidArgument("BareX not installed");
    BarexContext::Submission guard(*context_);
    if (!guard) return Status::InvalidArgument("BareX stopped");
    return context_->add(desc, opts.perm);
}

Status BarexTransport::addMemoryBuffer(std::vector<BufferDesc>& descs,
                                       const MemoryOptions& opts) {
    for (size_t i = 0; i < descs.size(); ++i) {
        auto status = addMemoryBuffer(descs[i], opts);
        if (status.ok()) continue;
        while (i > 0) {
            auto rollback = removeMemoryBuffer(descs[--i]);
            if (!rollback.ok()) LOG(ERROR) << rollback.ToString();
        }
        return status;
    }
    return Status::OK();
}

Status BarexTransport::removeMemoryBuffer(BufferDesc& desc) {
    return context_ ? context_->remove(desc, !desc.transport_attrs.count(BAREX))
                    : Status::OK();
}

bool BarexTransport::tracksLocalBuffer(const BufferDesc& desc) const {
    return context_ && context_->tracks(desc);
}

bool BarexTransport::hasQuarantinedBuffer(const BufferDesc& desc) const {
    return context_ && context_->quarantined(desc);
}

Status BarexTransport::removeQuarantinedBuffer(const BufferDesc& desc) {
    auto range = desc;
    return context_ ? context_->remove(range, true) : Status::OK();
}

}  // namespace mooncake::tent
