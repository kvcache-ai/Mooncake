// Copyright 2025 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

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
    bool managesRegistrations() const override { return true; }
    RegistrationState registrationState(const BufferDesc& desc) const override;
    Status retryRegistrationCleanup(const BufferDesc& desc) override;

    const char* getName() const override { return "barex"; }

   private:
    std::unique_ptr<BarexContext> context_;
};

}  // namespace mooncake::tent
