#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include <ylt/struct_pack.hpp>

#include "common/p2p_rpc_types.h"
#include "master/p2p_rpc_service.h"

namespace mooncake {
namespace {

// Pin the RPC IDs derived from the snake_case handler names.
static_assert(coro_rpc::func_id<&P2PMasterRpcService::register_client>() ==
              438598870u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::unregister_client>() ==
              2888601760u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::heartbeat>() ==
              2516420401u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::query_client_status>() ==
              2680751596u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::mount_segment>() ==
              2670218933u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::unmount_segment>() ==
              590036727u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::get_read_route>() ==
              740273948u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::batch_get_read_route>() ==
              2632161286u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::get_write_route>() ==
              47456677u);
static_assert(
    coro_rpc::func_id<&P2PMasterRpcService::batch_get_write_route>() ==
    1711057943u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::publish_route>() ==
              3900872832u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::withdraw_route>() ==
              73594110u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::batch_withdraw_route>() ==
              3132309980u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::batch_sync_routes>() ==
              3828637986u);
static_assert(coro_rpc::func_id<&P2PMasterRpcService::service_ready>() ==
              4228294436u);
static_assert(
    coro_rpc::func_id<&P2PMasterRpcService::heartbeat_service_ready>() ==
    938720678u);

static_assert(
    std::is_same_v<decltype(P2PGetReadRouteRequest::key), std::string_view>);
static_assert(std::is_same_v<decltype(P2PBatchGetReadRouteRequest::keys),
                             std::vector<std::string_view>>);
static_assert(
    std::is_same_v<decltype(P2PGetWriteRouteRequest::key), std::string_view>);
static_assert(std::is_same_v<decltype(P2PBatchGetWriteRouteRequest::keys),
                             std::vector<std::string_view>>);
static_assert(
    std::is_same_v<decltype(P2PPublishRouteRequest::key), std::string_view>);
static_assert(
    std::is_same_v<decltype(P2PWithdrawRouteRequest::key), std::string_view>);
static_assert(std::is_same_v<decltype(P2PBatchWithdrawRouteRequest::key),
                             std::string_view>);
static_assert(
    std::is_same_v<decltype(P2PPublishRouteOperation::key), std::string_view>);
static_assert(
    std::is_same_v<decltype(P2PWithdrawRouteOperation::key), std::string_view>);

TEST(P2PRpcTypesTest, HeartbeatCarriesClientServiceState) {
    P2PHeartbeatRequest request;
    EXPECT_EQ(request.service_state, P2PClientServiceState::INITIALIZING);
    request.client_id = {1, 2};
    for (auto state :
         {P2PClientServiceState::INITIALIZING, P2PClientServiceState::DEGRADED,
          P2PClientServiceState::LOCAL_ONLY, P2PClientServiceState::STOPPING,
          P2PClientServiceState::STOPPED, P2PClientServiceState::ONLINE}) {
        request.service_state = state;
        auto bytes = struct_pack::serialize(request);
        auto decoded = struct_pack::deserialize<P2PHeartbeatRequest>(bytes);
        ASSERT_TRUE(decoded.has_value());
        EXPECT_EQ(decoded->client_id, request.client_id);
        EXPECT_EQ(decoded->service_state, state);
    }
}

TEST(P2PRpcTypesTest, BatchRouteKeysDeserializeAsBufferViews) {
    const std::string publish_key = "publish-key";
    const std::string withdraw_key = "withdraw-key";
    P2PBatchSyncRoutesRequest request;
    request.client_id = {1, 2};
    request.publish_operations = {{
        .key = publish_key,
        .object_size = 1024,
        .segment_id = {3, 4},
    }};
    request.withdraw_operations = {{
        .key = withdraw_key,
        .segment_id = {5, 6},
    }};

    auto buffer = struct_pack::serialize(request);
    P2PBatchSyncRoutesRequest decoded;
    ASSERT_FALSE(struct_pack::deserialize_to(decoded, buffer));
    ASSERT_EQ(decoded.publish_operations.size(), 1);
    ASSERT_EQ(decoded.withdraw_operations.size(), 1);
    EXPECT_EQ(decoded.publish_operations[0].key, publish_key);
    EXPECT_EQ(decoded.withdraw_operations[0].key, withdraw_key);

    const auto buffer_begin = reinterpret_cast<uintptr_t>(buffer.data());
    const auto buffer_end = buffer_begin + buffer.size();
    const auto is_buffer_view = [&](std::string_view value) {
        const auto view_begin = reinterpret_cast<uintptr_t>(value.data());
        return view_begin >= buffer_begin &&
               view_begin + value.size() <= buffer_end;
    };
    EXPECT_TRUE(is_buffer_view(decoded.publish_operations[0].key));
    EXPECT_TRUE(is_buffer_view(decoded.withdraw_operations[0].key));
}

}  // namespace
}  // namespace mooncake
