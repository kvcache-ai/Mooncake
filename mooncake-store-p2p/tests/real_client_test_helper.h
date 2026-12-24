#pragma once

#include "client/p2p_real_client.h"

namespace mooncake {

// Callers retain the locking used for direct member access.
struct RealClientTestHelper {
    using MappedShm = RealClient::MappedShm;
    using ShmContext = RealClient::ShmContext;

    static auto map_shm(RealClient& client, int fd, uint64_t base, size_t size,
                        bool local, const UUID& id) {
        return client.map_shm_internal_(fd, base, size, local, id);
    }

    static auto find_shm_context(RealClient& client, const UUID& id) {
        return client.find_shm_context_(id);
    }

    static bool shm_mappings_empty(const ShmContext& context) {
        SharedMutexLocker lock(&context.mutex, SHARED_LOCK);
        return context.mapped_shms.empty();
    }

    static auto& shm_mutex(RealClient& client) {
        return client.dummy_client_mutex_;
    }

    static auto& shm_contexts(RealClient& client) {
        return client.shm_contexts_;
    }

    static auto& quarantine_mutex(RealClient& client) {
        return client.quarantine_mutex_;
    }

    static auto& quarantined_shms(RealClient& client) {
        return client.quarantine_shms_;
    }

    static bool ipc_thread_joinable(const RealClient& client) {
        return client.ipc_acceptor_.joinable();
    }

    static bool ipc_running(const RealClient& client) {
        return client.ipc_acceptor_.running();
    }

    static bool dummy_monitor_joinable(const RealClient& client) {
        return client.dummy_client_monitor_thread_.joinable();
    }

    static auto native_client(const RealClient& client) {
        return std::atomic_load(&client.client_service_);
    }

    static uint16_t dummy_rpc_port(const RealClient& client) {
        return client.dummy_rpc_server_ ? client.dummy_rpc_server_->port() : 0;
    }

    // Only the two handler-drain cases use this after setup without Dummy RPC.
    // Real teardown owns/stops the server; no owning pointer escapes.
    template <typename Handler>
    static auto start_paused_dummy_read_server(RealClient& client,
                                               Handler& handler) {
        client.dummy_rpc_server_ =
            std::make_unique<coro_rpc::coro_rpc_server>(2, 0, "127.0.0.1");
        client.dummy_rpc_server_->register_handler<&Handler::read>(&handler);
        return client.dummy_rpc_server_->async_start();
    }
};

}  // namespace mooncake
