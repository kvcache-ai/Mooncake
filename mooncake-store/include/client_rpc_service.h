#pragma once

#include <ylt/coro_rpc/coro_rpc_server.hpp>

namespace mooncake {

class RealClient;

void RegisterClientRpcService(coro_rpc::coro_rpc_server &server,
                              RealClient &real_client);

}  // namespace mooncake
