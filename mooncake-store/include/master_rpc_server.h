#pragma once

#include <functional>
#include <memory>
#include <string>

#include "replica.h"
#include "rpc_types.h"
#include "types.h"

namespace mooncake {

class WrappedMasterService;

// Optional test-only hooks for intercepting KvService batch RPCs on a
// MasterRpcServer without re-implementing the whole server.
struct MasterRpcKvHooks {
    std::function<
        std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>(
            const UUID& client_id, const std::vector<PutStartItem>& items,
            const ReplicateConfig& policy, bool upsert,
            const std::string& tenant_id)>
        batch_put_start;
    std::function<std::vector<tl::expected<void, ErrorCode>>(
        const UUID& client_id, const std::vector<PutRevokeItem>& items,
        ReplicaType replica_type, bool upsert, const std::string& tenant_id)>
        batch_put_revoke;
};

// Native brpc::Server + brpc_fast::FastMasterService host for Mooncake Master.
// Keeps brpc headers out of public Store headers while exposing full server
// configuration and thread-safe two-phase Stop/Join lifecycle required by HA
// MasterServiceSupervisor, standalone master, and EmbeddedMaster.
class MasterRpcServer {
   public:
    struct Options {
        std::string address{"0.0.0.0"};
        int port{50051};
        int num_threads{0};            // 0 uses bRPC default
        int idle_timeout_seconds{-1};  // <=0 disables idle connection close
        int max_concurrency{0};        // 0 means unlimited
        bool enable_builtin_services{false};
    };

    MasterRpcServer();
    ~MasterRpcServer();

    MasterRpcServer(const MasterRpcServer&) = delete;
    MasterRpcServer& operator=(const MasterRpcServer&) = delete;

    // Registers all Master RPC services backed by `service`.
    // Must be called before Start(). Caller must keep `service` alive until
    // Join() returns (or this MasterRpcServer is destroyed).
    bool RegisterService(WrappedMasterService& service,
                         MasterRpcKvHooks hooks = {});

    // Binds and starts serving (non-blocking). Returns false on bind/start
    // failure or if RequestStop() was already called.
    bool Start(const Options& options);

    // Thread-safe, idempotent, non-blocking stop signal. Safe to invoke from
    // signal watchers, HA leadership callbacks, or OpLog terminal callbacks.
    void RequestStop(int closewait_ms = 0);

    // Blocks until the server stops and all in-flight RPCs have completed.
    void Join();

    [[nodiscard]] int port() const;
    [[nodiscard]] bool is_running() const;

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake
