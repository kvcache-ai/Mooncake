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

#pragma once

#include "tent/runtime/transport.h"

namespace mooncake::tent {

class BarexContext;

// The SDK and its include-path switches stay private to tent_xport_barex.
class BarexTransport final : public Transport {
   public:
    BarexTransport();
    ~BarexTransport() override;

    Status install(std::string& local_name,
                   std::shared_ptr<ControlService> metadata,
                   std::shared_ptr<Topology> topology,
                   std::shared_ptr<Config> conf = nullptr) override;
    Status uninstall() override;
    Status quiesce() override;

    Status allocateSubBatch(SubBatchRef& batch, size_t limit) override;
    Status freeSubBatch(SubBatchRef& batch) override;
    Status submitTransferTasks(SubBatchRef batch,
                               const std::vector<Request>& requests) override;
    Status getTransferStatus(SubBatchRef batch, int index,
                             TransferStatus& status) override;

    Status addMemoryBuffer(BufferDesc& desc,
                           const MemoryOptions& opts) override;
    Status addMemoryBuffer(std::vector<BufferDesc>& descs,
                           const MemoryOptions& opts) override;
    Status removeMemoryBuffer(BufferDesc& desc) override;
    bool tracksLocalBuffer(const BufferDesc& desc) const override;
    bool hasQuarantinedBuffer(const BufferDesc& desc) const override;
    Status removeQuarantinedBuffer(const BufferDesc& desc) override;

    const char* getName() const override { return "barex"; }

   private:
    std::unique_ptr<BarexContext> context_;
};

}  // namespace mooncake::tent
