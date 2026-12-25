#pragma once

#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "engram_coordinator.h"
#include "gather_read_directory.h"
#include "rpc_worker_pool.h"

namespace mooncake {

// Ephemeral sibling RPC services co-hosted on the master server with zero
// dependency on MasterService / WrappedMasterService. State is runtime-only
// and does not participate in Master metadata, HA OpLog, or snapshots.
struct SiblingRpcServices {
    EngramCoordinator engram_coordinator;
    store::GatherReadDirectory gather_directory;
};

// Registers sibling RPC handlers directly on coro_rpc_server.
// GatherReadDirectory runs inline on IO threads; EngramCoordinator runs on
// worker_pool when provided (matching its prior pooled dispatch) or inline on
// IO threads when worker_pool is nullptr.
inline void RegisterSiblingRpcServices(coro_rpc::coro_rpc_server& server,
                                       SiblingRpcServices& siblings,
                                       RpcWorkerPool* worker_pool = nullptr) {
    if (worker_pool != nullptr) {
        worker_pool->RegisterInline<&store::GatherReadDirectory::Publish>(
            server, siblings.gather_directory);
        worker_pool->RegisterInline<&store::GatherReadDirectory::Resolve>(
            server, siblings.gather_directory);
        worker_pool->Register<&EngramCoordinator::EngramControl>(
            server, siblings.engram_coordinator);
    } else {
        server.register_handler<&store::GatherReadDirectory::Publish,
                                &store::GatherReadDirectory::Resolve>(
            &siblings.gather_directory);
        server.register_handler<&EngramCoordinator::EngramControl>(
            &siblings.engram_coordinator);
    }
}

}  // namespace mooncake
