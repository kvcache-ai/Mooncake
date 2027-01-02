// Deliberately includes ONLY header-only RPC contract and sibling headers (no
// rpc_service.h, no master_service.h, no coro_rpc_server.hpp) to verify that
// client-side wire contracts compile completely decoupled from Master server
// internals.
#include <gtest/gtest.h>

#include <cstdint>
#include <string_view>
#include <type_traits>

#include <ylt/struct_pack.hpp>
#include <ylt/struct_pack/md5_constexpr.hpp>
#include <ylt/util/type_traits.h>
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

// coro_rpc serializes the argument pack directly. A zero-argument RPC has
// no request body, and a single argument is encoded without a tuple wrapper.
template <typename Result, typename... Args>
consteval uint32_t RequestCode(Result (MasterRpcContract::*)(Args...)) {
    if constexpr (sizeof...(Args) == 0) {
        return 0;
    } else {
        return struct_pack::get_type_code<std::remove_cvref_t<Args>...>();
    }
}

template <auto Method>
void ExpectPayloadCodes(uint32_t request, uint32_t response) {
    using Result = ::util::function_return_type_t<decltype(Method)>;
    constexpr auto name = coro_rpc::get_func_name<Method>();
    EXPECT_EQ(RequestCode(Method), request) << name << " request";
    EXPECT_EQ(struct_pack::get_type_code<Result>(), response)
        << name << " response";
}

TEST(MasterRpcContractIsolationTest, RegisteredRpcPayloadsMatchWireBaseline) {
    // Request and response type codes recorded from 18f25623. A route can
    // keep its name while a nested field or variant changes its wire type.
    // Preserve existing rows when adding RPCs. Use struct_pack::compatible
    // for ignorable extensions or add a versioned RPC for a new layout.
    // The codes omit compatible fields and cannot detect swaps of fields
    // with identical types. Keep round-trip tests for those semantics.
    using Rpc = MasterRpcContract;
    ExpectPayloadCodes<&Rpc::ExistKey>(2096701144u, 2431123666u);
    ExpectPayloadCodes<&Rpc::ProbeKey>(2096701144u, 2431123666u);
    ExpectPayloadCodes<&Rpc::BatchExistKey>(16223586u, 710904924u);
    ExpectPayloadCodes<&Rpc::BatchProbeKey>(3076148548u, 710904924u);
    ExpectPayloadCodes<&Rpc::BatchQueryIp>(2716770822u, 4120181564u);
    ExpectPayloadCodes<&Rpc::BatchReplicaClear>(4204444442u, 3775446506u);

    ExpectPayloadCodes<&Rpc::GetReplicaListByRegex>(2096701144u, 4111722442u);
    ExpectPayloadCodes<&Rpc::GetReplicaList>(2096701144u, 868796286u);
    ExpectPayloadCodes<&Rpc::BatchGetReplicaList>(16223586u, 1699805294u);
    ExpectPayloadCodes<&Rpc::BatchGetReplicaListForAdmin>(16223586u,
                                                          1699805294u);
    ExpectPayloadCodes<&Rpc::GetReplicaListForAdmin>(2096701144u, 868796286u);

    ExpectPayloadCodes<&Rpc::PutStart>(2301329710u, 49074828u);
    ExpectPayloadCodes<&Rpc::ValidateColdWrite>(3361922578u, 481545268u);
    ExpectPayloadCodes<&Rpc::FinishColdWrite>(3361922578u, 2938661068u);
    ExpectPayloadCodes<&Rpc::ReattachColdWrite>(1234193034u, 2938661068u);
    ExpectPayloadCodes<&Rpc::PutEnd>(4100646620u, 2938661068u);
    ExpectPayloadCodes<&Rpc::PutRevoke>(460989066u, 2938661068u);
    ExpectPayloadCodes<&Rpc::BatchPutStart>(1146069996u, 1891884044u);
    ExpectPayloadCodes<&Rpc::BatchPutEnd>(3755317046u, 972837582u);
    ExpectPayloadCodes<&Rpc::BatchPutRevoke>(2498649412u, 972837582u);

    ExpectPayloadCodes<&Rpc::UpsertStart>(2301329710u, 49074828u);
    ExpectPayloadCodes<&Rpc::UpsertEnd>(4100646620u, 2938661068u);
    ExpectPayloadCodes<&Rpc::UpsertRevoke>(460989066u, 2938661068u);
    ExpectPayloadCodes<&Rpc::BatchUpsertStart>(1146069996u, 1891884044u);
    ExpectPayloadCodes<&Rpc::BatchUpsertEnd>(3007927254u, 972837582u);
    ExpectPayloadCodes<&Rpc::BatchUpsertRevoke>(3590919318u, 972837582u);

    ExpectPayloadCodes<&Rpc::Remove>(417898478u, 2938661068u);
    ExpectPayloadCodes<&Rpc::RemoveByRegex>(417898478u, 3090383358u);
    ExpectPayloadCodes<&Rpc::RemoveAll>(1218888308u, 2254858292u);
    ExpectPayloadCodes<&Rpc::BatchUpdateSoftPin>(1864211008u, 972837582u);
    ExpectPayloadCodes<&Rpc::BatchRemove>(427465888u, 972837582u);

    ExpectPayloadCodes<&Rpc::MountSegment>(2666991022u, 2938661068u);
    ExpectPayloadCodes<&Rpc::MountNoFSegment>(1895609306u, 2938661068u);
    ExpectPayloadCodes<&Rpc::ReMountSegment>(3334892424u, 2938661068u);
    ExpectPayloadCodes<&Rpc::ReMountNoFSegment>(3286093078u, 2938661068u);
    ExpectPayloadCodes<&Rpc::UnmountSegment>(3569685216u, 2938661068u);
    ExpectPayloadCodes<&Rpc::GracefulUnmountSegment>(2382966428u, 2938661068u);
    ExpectPayloadCodes<&Rpc::UnmountNoFSegment>(3569685216u, 2938661068u);
    ExpectPayloadCodes<&Rpc::GetAllNoFSegments>(0u, 2351385414u);
    ExpectPayloadCodes<&Rpc::GetNoFSegmentsByName>(2647652982u, 2863693226u);
    ExpectPayloadCodes<&Rpc::GetFsdir>(0u, 481545268u);
    ExpectPayloadCodes<&Rpc::GetStorageConfig>(0u, 2629134570u);
    ExpectPayloadCodes<&Rpc::Ping>(1013810144u, 1948946258u);
    ExpectPayloadCodes<&Rpc::ServiceReady>(0u, 481545268u);

    ExpectPayloadCodes<&Rpc::MountLocalDiskSegment>(3063039596u, 2938661068u);
    ExpectPayloadCodes<&Rpc::UnmountLocalDiskSegment>(1013810144u, 2938661068u);
    ExpectPayloadCodes<&Rpc::OffloadObjectHeartbeat>(3218410510u, 336551868u);
    ExpectPayloadCodes<&Rpc::PollRemoveAll>(1013810144u, 2431123666u);
    ExpectPayloadCodes<&Rpc::ReportSsdCapacity>(1890075108u, 2938661068u);
    ExpectPayloadCodes<&Rpc::NotifyOffloadSuccess>(177951984u, 2938661068u);
    ExpectPayloadCodes<&Rpc::PromotionObjectHeartbeat>(1013810144u,
                                                       1917220070u);
    ExpectPayloadCodes<&Rpc::RegisterPrefetchTask>(1780548084u, 2938661068u);
    ExpectPayloadCodes<&Rpc::PromotionAllocStart>(3337038284u, 855922960u);
    ExpectPayloadCodes<&Rpc::NotifyPromotionSuccess>(1780548084u, 2938661068u);
    ExpectPayloadCodes<&Rpc::NotifyPromotionFailure>(1780548084u, 2938661068u);

    ExpectPayloadCodes<&Rpc::CreateDrainJob>(1881903404u, 2409344650u);
    ExpectPayloadCodes<&Rpc::CreateTimedDrainJob>(4095262842u, 2409344650u);
    ExpectPayloadCodes<&Rpc::QueryDrainJob>(1013810144u, 1929713958u);
    ExpectPayloadCodes<&Rpc::ListDrainJobs>(428574388u, 2396133500u);
    ExpectPayloadCodes<&Rpc::CancelDrainJob>(1013810144u, 2938661068u);
    ExpectPayloadCodes<&Rpc::QuerySegmentStatus>(2647652982u, 2555505064u);
    ExpectPayloadCodes<&Rpc::QuerySegmentStatusById>(1013810144u, 2555505064u);

    // Unreleased weight metadata adds last_accessed_at_ms in schema 5.
    // These response baselines intentionally advance with that wire layout;
    // clients and servers must upgrade together. Request layouts are unchanged.
    ExpectPayloadCodes<&Rpc::BeginWeightImport>(3409547828u, 3165575744u);
    ExpectPayloadCodes<&Rpc::BeginWeightUpsert>(1591428316u, 3165575744u);
    ExpectPayloadCodes<&Rpc::CommitWeightUpsert>(1040050018u, 4286902604u);
    ExpectPayloadCodes<&Rpc::AbortWeightUpsert>(1040050018u, 4286902604u);
    ExpectPayloadCodes<&Rpc::GetWeightLineage>(3708046448u, 4286902604u);
    ExpectPayloadCodes<&Rpc::CommitWeightImport>(629321034u, 3165575744u);
    ExpectPayloadCodes<&Rpc::AbortWeightImport>(3095866534u, 3165575744u);
    ExpectPayloadCodes<&Rpc::GetWeightRevision>(2350024402u, 2205024054u);
    ExpectPayloadCodes<&Rpc::ListWeightRevisions>(2882562102u, 1072510534u);
    ExpectPayloadCodes<&Rpc::UpdateWeightPolicy>(3309204238u, 3165575744u);
    ExpectPayloadCodes<&Rpc::AcquireWeightRevisionLease>(1225024386u,
                                                         101200652u);
    ExpectPayloadCodes<&Rpc::RenewWeightRevisionLease>(1704449134u, 101200652u);
    ExpectPayloadCodes<&Rpc::ReleaseWeightRevisionLease>(2041218572u,
                                                         1784310536u);
    ExpectPayloadCodes<&Rpc::StartWeightResidencyOperation>(1581819208u,
                                                            3043610202u);
    ExpectPayloadCodes<&Rpc::QueryWeightOperation>(2041218572u, 3043610202u);
    ExpectPayloadCodes<&Rpc::DeleteWeightRevision>(3095866534u, 3165575744u);

    ExpectPayloadCodes<&Rpc::CreateCopyTask>(1581501202u, 2409344650u);
    ExpectPayloadCodes<&Rpc::CreateMoveTask>(824028026u, 2409344650u);
    ExpectPayloadCodes<&Rpc::CancelTask>(533600670u, 2938661068u);
    ExpectPayloadCodes<&Rpc::IsTaskCancellationRequested>(3569685216u,
                                                          2431123666u);
    ExpectPayloadCodes<&Rpc::QueryTask>(1013810144u, 47545830u);
    ExpectPayloadCodes<&Rpc::ListTasks>(549457976u, 677715604u);
    ExpectPayloadCodes<&Rpc::FetchTasks>(1973066628u, 1507935526u);
    ExpectPayloadCodes<&Rpc::MarkTaskToComplete>(570859010u, 2938661068u);

    ExpectPayloadCodes<&Rpc::CopyStart>(3049119002u, 550802594u);
    ExpectPayloadCodes<&Rpc::DynamicReplicaCopyStart>(1316535822u, 550802594u);
    ExpectPayloadCodes<&Rpc::CopyEnd>(1780548084u, 2938661068u);
    ExpectPayloadCodes<&Rpc::DynamicReplicaCopyEnd>(2715438266u, 2938661068u);
    ExpectPayloadCodes<&Rpc::CopyRevoke>(1780548084u, 2938661068u);
    ExpectPayloadCodes<&Rpc::DynamicReplicaCopyRevoke>(2715438266u,
                                                       2938661068u);
    ExpectPayloadCodes<&Rpc::MoveStart>(4012828428u, 3083434702u);
    ExpectPayloadCodes<&Rpc::MoveEnd>(1780548084u, 2938661068u);
    ExpectPayloadCodes<&Rpc::MoveRevoke>(1780548084u, 2938661068u);

    ExpectPayloadCodes<&Rpc::BatchRevokeSharedKv>(1680366360u, 972837582u);
    ExpectPayloadCodes<&Rpc::BatchFinishLocalDiskPut>(1215238516u, 972837582u);
    ExpectPayloadCodes<&Rpc::InvalidateSharedKv>(275105056u, 2938661068u);
    ExpectPayloadCodes<&Rpc::EvictDiskReplica>(4101975658u, 2938661068u);
    ExpectPayloadCodes<&Rpc::EvictDiskReplicaIfCurrent>(2713804912u,
                                                        2431123666u);
    ExpectPayloadCodes<&Rpc::BatchEvictDiskReplica>(3508869234u, 972837582u);
    ExpectPayloadCodes<&Rpc::BatchEvictLocalDiskBuckets>(1001046772u,
                                                         972837582u);
}

}  // namespace
}  // namespace mooncake
