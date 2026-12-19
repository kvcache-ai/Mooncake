#pragma once

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/p2p_client_config_builder.h"

#define private public
#include "client/p2p_client_service.h"
#undef private

#include "client/data_manager.h"
#include "test_p2p_server_helpers.h"

namespace mooncake::testing {

class P2PClientIntegrationTestBase : public ::testing::Test {
   protected:
    static std::shared_ptr<P2PClientService> CreateP2PClient(
        const std::string& host_name, uint32_t rpc_port = 0,
        const std::string& local_transfer_mode = "te",
        TransferDirectionMode transfer_direction_mode =
            TransferDirectionMode::REVERSE,
        size_t te_async_poll_worker_num = 32) {
        auto config =
            P2PClientConfigBuilder::build_p2p_real_client(
                host_name, "P2PHANDSHAKE", "tcp", std::nullopt, master_address_,
                R"({"tiers": [{"type": "DRAM", "capacity": 67108864, "priority": 100}]})",
                /*local_buffer_size=*/0, nullptr, "", rpc_port)
                .value();
        if (local_transfer_mode == "te") {
            config.local_transfer_mode = LocalTransferMode::TE;
        } else {
            config.local_transfer_mode = LocalTransferMode::MEMCPY;
        }
        config.transfer_direction_mode = transfer_direction_mode;
        config.te_async_poll_worker_num = te_async_poll_worker_num;

        config.async_sender_thread_count = 0;
        // Endpoint behavior is covered by the dedicated HTTP fixture.
        config.enable_http_server = false;

        auto client = std::make_shared<P2PClientService>(
            config.metadata_connstring, config.http_port,
            config.enable_http_server, config.labels);

        auto err = client->Init(config);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "P2P fixture initialization failed: " << err;
            ADD_FAILURE() << "Init failed: " << static_cast<int>(err);
            return nullptr;
        }

        if (!WaitForRoutableClient(client->GetMasterClient(),
                                   client->GetClientID())) {
            ADD_FAILURE() << "Client did not become routable";
            return nullptr;
        }
        return client;
    }

    // Allocate from the client's already registered pool. Keep handles until
    // the per-test fixture is destroyed, including on assertion failures.
    std::span<char> MakeBuffer(const std::shared_ptr<P2PClientService>& client,
                               size_t size, char value = 0) {
        const auto& pool = client->local_buffer_allocator_;
        if (!pool) {
            LOG(ERROR) << "Test client has no local buffer pool";
            throw std::bad_alloc();
        }
        auto buffer = pool->allocate(size);
        if (!buffer) {
            LOG(ERROR) << "Failed to allocate test buffer, size=" << size;
            throw std::bad_alloc();
        }
        auto* ptr = static_cast<char*>(buffer->ptr());
        buffers_.push_back(std::move(*buffer));
        std::memset(ptr, value, size);
        return {ptr, size};
    }

    std::span<char> MakeBuffer(const std::shared_ptr<P2PClientService>& client,
                               std::string_view data) {
        auto buffer = MakeBuffer(client, data.size());
        std::memcpy(buffer.data(), data.data(), data.size());
        return buffer;
    }

    inline static std::string master_address_;
    inline static std::shared_ptr<P2PClientService> client_;

   private:
    std::vector<BufferHandle> buffers_;
};

inline P2PClientMetric* GetP2PMetrics(P2PClientService* c) {
    return c->GetMetrics();
}

}  // namespace mooncake::testing
