// Deliberately includes ONLY header-only RPC contract and sibling headers (no
// rpc_service.h, no master_service.h, no coro_rpc_server.hpp) to verify that
// client-side wire contracts compile completely decoupled from Master server
// internals.
#include <gtest/gtest.h>

#include <cstdint>
#include <string_view>

#include <ylt/struct_pack/md5_constexpr.hpp>
#include <ylt/util/utils.hpp>

#include "engram_coordinator.h"
#include "gather_read_directory.h"
#include "master_rpc_contract.h"

namespace mooncake {
namespace {

consteval uint32_t WireHash(std::string_view qualified_name) {
    return struct_pack::MD5::MD5Hash32Constexpr(qualified_name.data(),
                                                qualified_name.size());
}

TEST(MasterRpcContractIsolationTest, WireFuncIdsMatchLegacyQualifiedNames) {
    static_assert(coro_rpc::func_id<&MasterRpcContract::ExistKey>() ==
                  WireHash("mooncake::WrappedMasterService::ExistKey"));
    static_assert(coro_rpc::func_id<&MasterRpcContract::GetReplicaList>() ==
                  WireHash("mooncake::WrappedMasterService::GetReplicaList"));
    static_assert(coro_rpc::func_id<&MasterRpcContract::PutStart>() ==
                  WireHash("mooncake::WrappedMasterService::PutStart"));
    static_assert(coro_rpc::func_id<&MasterRpcContract::BatchPutStart>() ==
                  WireHash("mooncake::WrappedMasterService::BatchPutStart"));
    static_assert(coro_rpc::func_id<&MasterRpcContract::PutStartStrict>() ==
                  WireHash("mooncake::WrappedMasterService::PutStartStrict"));
    static_assert(
        coro_rpc::func_id<&MasterRpcContract::BatchPutStartStrict>() ==
        WireHash("mooncake::WrappedMasterService::BatchPutStartStrict"));
    static_assert(coro_rpc::func_id<&MasterRpcContract::MountSegment>() ==
                  WireHash("mooncake::WrappedMasterService::MountSegment"));
    static_assert(coro_rpc::func_id<&MasterRpcContract::Ping>() ==
                  WireHash("mooncake::WrappedMasterService::Ping"));
    static_assert(coro_rpc::func_id<&MasterRpcContract::ServiceReady>() ==
                  WireHash("mooncake::WrappedMasterService::ServiceReady"));
    static_assert(coro_rpc::func_id<&MasterRpcContract::CalcCacheStats>() ==
                  WireHash("mooncake::WrappedMasterService::CalcCacheStats"));
    static_assert(
        coro_rpc::func_id<&MasterRpcContract::BeginWeightImport>() ==
        WireHash("mooncake::WrappedMasterService::BeginWeightImport"));
    static_assert(coro_rpc::func_id<&MasterRpcContract::CreateDrainJob>() ==
                  WireHash("mooncake::WrappedMasterService::CreateDrainJob"));
    static_assert(
        coro_rpc::func_id<&MasterRpcContract::RegisterPrefetchTask>() ==
        WireHash("mooncake::WrappedMasterService::RegisterPrefetchTask"));

    static_assert(coro_rpc::func_id<&EngramCoordinator::EngramControl>() ==
                  WireHash("mooncake::WrappedMasterService::EngramControl"));
    static_assert(coro_rpc::func_id<&store::GatherReadDirectory::Publish>() ==
                  WireHash("mooncake::store::GatherReadDirectory::Publish"));
    static_assert(coro_rpc::func_id<&store::GatherReadDirectory::Resolve>() ==
                  WireHash("mooncake::store::GatherReadDirectory::Resolve"));

    EXPECT_EQ(coro_rpc::get_func_name<&MasterRpcContract::ExistKey>(),
              "mooncake::WrappedMasterService::ExistKey");
    EXPECT_EQ(coro_rpc::get_func_name<&EngramCoordinator::EngramControl>(),
              "mooncake::WrappedMasterService::EngramControl");
    EXPECT_EQ(coro_rpc::get_func_name<&store::GatherReadDirectory::Publish>(),
              "mooncake::store::GatherReadDirectory::Publish");
    EXPECT_EQ(coro_rpc::get_func_name<&store::GatherReadDirectory::Resolve>(),
              "mooncake::store::GatherReadDirectory::Resolve");
}

}  // namespace
}  // namespace mooncake
