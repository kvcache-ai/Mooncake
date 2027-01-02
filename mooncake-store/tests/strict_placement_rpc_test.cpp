#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "dummy_client.h"
#include "master_client.h"
#include "rpc_service.h"

namespace mooncake {
namespace {

constexpr size_t kMiB = 1024 * 1024;
constexpr size_t kCapacity = 16 * kMiB;
constexpr char kHomeEndpoint[] = "127.0.0.1:21001";
constexpr char kOtherEndpoint[] = "127.0.0.1:21002";

class StrictPlacementRpc : public ::testing::Test {
   protected:
    void Start(bool legacy = false) {
        WrappedMasterServiceConfig config;
        config.enable_metric_reporting = false;
        config.default_kv_lease_ttl = 5000;
        config.memory_allocator = BufferAllocatorType::OFFSET;
        service = std::make_unique<WrappedMasterService>(config);
        server = std::make_unique<coro_rpc::coro_rpc_server>(
            2, 0, "127.0.0.1", std::chrono::seconds(0), true);
        if (legacy) {
            server->register_handler<&WrappedMasterService::ServiceReady,
                                     &WrappedMasterService::PutStart,
                                     &WrappedMasterService::BatchPutStart>(
                service.get());
        } else {
            RegisterRpcService(*server, *service);
        }
        auto started = server->async_start();
        ASSERT_FALSE(started.hasResult());
        ASSERT_GT(server->port(), 0);
        ASSERT_EQ(client.Connect("127.0.0.1:" + std::to_string(server->port())),
                  ErrorCode::OK);
        ASSERT_NO_FATAL_FAILURE(Mount("home", 0x300000000, kHomeEndpoint));
        ASSERT_NO_FATAL_FAILURE(Mount("other", 0x400000000, kOtherEndpoint));
    }

    void Mount(const std::string& name, uintptr_t base,
               const std::string& endpoint, const std::string& domain = "") {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.host_id = name + "-host";
        segment.base = base;
        segment.size = kCapacity;
        segment.te_endpoint = endpoint;
        segment.protocol = domain.empty() ? "tcp" : "mnnvl";
        if (!domain.empty()) {
            segment.physical_placement =
                PhysicalPlacement{domain, "rack1", "tray1", 3, 0};
        }
        ASSERT_TRUE(service->MountSegment(segment, writer));
    }

    void ExpectUsage(const std::string& name, size_t bytes) {
        const auto usage = service->QuerySegmentForAdmin(name);
        ASSERT_TRUE(usage);
        EXPECT_EQ(usage->first, bytes);
    }

    void ExpectEndpoint(const std::vector<Replica::Descriptor>& replicas,
                        const std::string& endpoint) {
        ASSERT_EQ(replicas.size(), 1u);
        ASSERT_TRUE(replicas.front().is_memory_replica());
        EXPECT_EQ(replicas.front()
                      .get_memory_descriptor()
                      .buffer_descriptor.transport_endpoint_,
                  endpoint);
    }

    std::unique_ptr<WrappedMasterService> service;
    std::unique_ptr<coro_rpc::coro_rpc_server> server;
    UUID writer = generate_uuid();
    MasterClient client{writer};
};

class TwoKeyBatchPlacement : public StrictPlacementRpc,
                             public ::testing::WithParamInterface<bool> {};

TEST_P(TwoKeyBatchPlacement, OnlyBestEffortSpillsTheSecondKey) {
    ASSERT_NO_FATAL_FAILURE(Start());
    const bool strict = GetParam();
    ReplicateConfig config;
    config.preferred_segments = {"home"};
    if (strict) config.allowed_memory_segments = config.preferred_segments;
    const auto results = client.BatchPutStart(
        {"first", "second"}, {{12 * kMiB}, {8 * kMiB}}, config);
    ASSERT_EQ(results.size(), 2u);
    ASSERT_TRUE(results[0]);
    ExpectEndpoint(*results[0], kHomeEndpoint);
    if (strict) {
        ASSERT_FALSE(results[1]);
        EXPECT_EQ(results[1].error(), ErrorCode::NO_AVAILABLE_HANDLE);
    } else {
        ASSERT_TRUE(results[1]);
        ExpectEndpoint(*results[1], kOtherEndpoint);
        ASSERT_TRUE(
            client.PutEnd({"second", std::nullopt}, ReplicaType::MEMORY));
    }
    ASSERT_TRUE(client.PutEnd({"first", std::nullopt}, ReplicaType::MEMORY));
    const auto first = client.GetReplicaList("first");
    ASSERT_TRUE(first);
    ExpectEndpoint(first->replicas, kHomeEndpoint);
    const auto second = client.GetReplicaList("second");
    if (strict) {
        ASSERT_FALSE(second);
        EXPECT_EQ(second.error(), ErrorCode::OBJECT_NOT_FOUND);
    } else {
        ASSERT_TRUE(second);
        ExpectEndpoint(second->replicas, kOtherEndpoint);
    }
    ExpectUsage("home", 12 * kMiB);
    ExpectUsage("other", strict ? 0 : 8 * kMiB);
}

INSTANTIATE_TEST_SUITE_P(PlacementMode, TwoKeyBatchPlacement, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& mode) {
                             return mode.param ? "Strict" : "BestEffort";
                         });

TEST_F(StrictPlacementRpc, ExhaustionDoesNotSpillOrStopTheBatch) {
    ASSERT_NO_FATAL_FAILURE(Start());
    ReplicateConfig config;
    config.allowed_memory_segments = std::vector<std::string>{"home"};
    config.preferred_segment = "other";
    config.host_id = "other-host";
    config.prefer_alloc_in_same_node = true;
    config.with_hard_pin = true;
    auto results =
        client.BatchPutStart({"first", "no-room", "later"},
                             {{12 * kMiB}, {8 * kMiB}, {kMiB}}, config);
    ASSERT_EQ(results.size(), 3u);
    ASSERT_TRUE(results[0]);
    ASSERT_FALSE(results[1]);
    EXPECT_EQ(results[1].error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_TRUE(results[2]);
    ExpectEndpoint(*results[0], kHomeEndpoint);
    ExpectEndpoint(*results[2], kHomeEndpoint);
    ExpectUsage("home", 13 * kMiB);
    ExpectUsage("other", 0);
    const auto completed =
        client.BatchPutEnd({{"first", std::nullopt}, {"later", std::nullopt}},
                           ReplicaType::MEMORY);
    ASSERT_EQ(completed.size(), 2u);
    EXPECT_TRUE(completed[0]);
    EXPECT_TRUE(completed[1]);
    auto missing = client.GetReplicaList("no-room");
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);

    config.allowed_memory_segments.reset();
    config.preferred_segment = "home";
    auto soft = client.PutStart("no-room", {8 * kMiB}, config);
    ASSERT_TRUE(soft);
    ExpectEndpoint(*soft, kOtherEndpoint);
}

TEST_F(StrictPlacementRpc, ReplicaCountIsBestEffortWithinAllowedSegments) {
    ASSERT_NO_FATAL_FAILURE(Start());
    ASSERT_NO_FATAL_FAILURE(Mount("spare", 0x500000000, "127.0.0.1:21003"));
    ReplicateConfig config;
    config.allowed_memory_segments = std::vector<std::string>{"other"};
    ASSERT_TRUE(client.PutStart("fill", {kCapacity}, config));
    ASSERT_TRUE(client.PutEnd({"fill", std::nullopt}, ReplicaType::MEMORY));

    config.allowed_memory_segments = std::vector<std::string>{"home", "other"};
    config.replica_num = 2;
    auto partial = client.PutStart("partial", {kCapacity}, config);
    ASSERT_TRUE(partial);
    ExpectEndpoint(*partial, kHomeEndpoint);
    ASSERT_TRUE(client.PutEnd({"partial", std::nullopt}, ReplicaType::MEMORY));
    const auto stored = client.GetReplicaList("partial");
    ASSERT_TRUE(stored);
    ExpectEndpoint(stored->replicas, kHomeEndpoint);
    ExpectUsage("spare", 0);

    auto blocked = client.PutStart("next", {kMiB}, config);
    ASSERT_FALSE(blocked);
    EXPECT_EQ(blocked.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_TRUE(client.Remove("fill", /*force=*/true));
    auto retry = client.PutStart("next", {kMiB}, config);
    ASSERT_TRUE(retry);
    ExpectEndpoint(*retry, kOtherEndpoint);
    ASSERT_TRUE(client.PutEnd({"next", std::nullopt}, ReplicaType::MEMORY));
    ExpectUsage("spare", 0);
}

TEST_F(StrictPlacementRpc, SinglePutUsesLogicalNamesAndValidatesTheList) {
    ASSERT_NO_FATAL_FAILURE(Start());
    ReplicateConfig config;
    for (const auto& names : std::vector<std::vector<std::string>>{
             {}, {"home", ""}, {kHomeEndpoint}, {"unmounted"}}) {
        config.allowed_memory_segments = names;
        auto result = client.PutStart("key", {kMiB}, config);
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    ExpectUsage("home", 0);
    ExpectUsage("other", 0);
    config.allowed_memory_segments =
        std::vector<std::string>{"unmounted", "other"};
    config.dfs_replica_num = 1;
    auto mixed = client.PutStart("key", {kMiB}, config);
    ASSERT_FALSE(mixed);
    EXPECT_EQ(mixed.error(), ErrorCode::INVALID_PARAMS);
    config.dfs_replica_num = 0;
    config.shared_nvme_kv_replica_num = 1;
    auto shared_kv = client.PutStart("key", {kMiB}, config);
    ASSERT_FALSE(shared_kv);
    EXPECT_EQ(shared_kv.error(), ErrorCode::INVALID_PARAMS);
    config.shared_nvme_kv_replica_num = 0;
    auto placed = client.PutStart("key", {kMiB}, config);
    ASSERT_TRUE(placed);
    ExpectEndpoint(*placed, kOtherEndpoint);
}

TEST_F(StrictPlacementRpc, UnknownNamesBecomeUsableAfterMount) {
    ASSERT_NO_FATAL_FAILURE(Start());
    ReplicateConfig config;
    config.allowed_memory_segments =
        std::vector<std::string>{"missing", "late"};
    const auto results =
        client.BatchPutStart({"a", "b"}, {{kMiB}, {kMiB}}, config);
    ASSERT_EQ(results.size(), 2u);
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }

    const std::string endpoint = "127.0.0.1:21003";
    ASSERT_NO_FATAL_FAILURE(Mount("late", 0x500000000, endpoint));
    auto retry = client.PutStart("a", {kMiB}, config);
    ASSERT_TRUE(retry);
    ExpectEndpoint(*retry, endpoint);
    ASSERT_TRUE(client.PutEnd({"a", std::nullopt}, ReplicaType::MEMORY));
}

TEST_F(StrictPlacementRpc, UpsertRejectsAllowlistOnClientAndMaster) {
    ASSERT_NO_FATAL_FAILURE(Start(/*legacy=*/true));
    ReplicateConfig config;
    config.allowed_memory_segments = std::vector<std::string>{"home"};
    auto single = client.UpsertStart("a", {kMiB}, config);
    ASSERT_FALSE(single);
    EXPECT_EQ(single.error(), ErrorCode::NOT_SUPPORTED);
    const auto batch =
        client.BatchUpsertStart({"a", "b"}, {{kMiB}, {kMiB}}, config);
    ASSERT_EQ(batch.size(), 2u);
    for (const auto& result : batch) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::NOT_SUPPORTED);
    }
    auto direct = service->UpsertStart(writer, "a", kMiB, config);
    ASSERT_FALSE(direct);
    EXPECT_EQ(direct.error(), ErrorCode::NOT_SUPPORTED);
    ExpectUsage("home", 0);
}

TEST_F(StrictPlacementRpc, RejectsDiskBackedWeightImport) {
    ASSERT_NO_FATAL_FAILURE(Start());
    const std::string key = "cold-weight";
    std::vector<WeightAffinityMappingEntry> layout{{key, kMiB, "tensor"}};
    auto begin = client.BeginWeightImport({
        .identity = {.tenant_id = "default",
                     .name_space = "placement",
                     .resource_id = "model",
                     .revision = "one",
                     .weight_generation = 1},
        .expected_payload_count = 1,
        .expected_logical_bytes = kMiB,
        .policy = WeightStoragePolicy{.preferred_residency =
                                          WeightResidencyState::COLD},
        .affinity_summary = {.affinity_count = 1,
                             .affinity_digest =
                                 ComputeWeightAffinityMappingSha256(layout)},
        .payload_layout = layout,
    });
    ASSERT_TRUE(begin && *begin);
    ReplicateConfig config;
    config.data_type = ObjectDataType::WEIGHT;
    config.group_ids =
        std::vector<std::string>{(*begin)->manifest.payload_group_id};
    config.residency_affinity_ids = std::vector<std::string>{"tensor"};
    config.allowed_memory_segments = std::vector<std::string>{"home"};
    auto result = client.PutStart(key, {kMiB}, config);
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::NOT_SUPPORTED);
    ExpectUsage("home", 0);
}

TEST_F(StrictPlacementRpc, OldMethodSetRejectsStrictButServesBestEffort) {
    ASSERT_NO_FATAL_FAILURE(Start(true));
    ReplicateConfig config;
    config.allowed_memory_segments = std::vector<std::string>{"home"};
    auto single = client.PutStart("one", {kMiB}, config);
    ASSERT_FALSE(single);
    EXPECT_EQ(single.error(), ErrorCode::RPC_NOT_SUPPORTED);
    auto batch =
        client.BatchPutStart({"two", "three"}, {{kMiB}, {kMiB}}, config);
    ASSERT_EQ(batch.size(), 2u);
    for (const auto& result : batch) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::RPC_NOT_SUPPORTED);
    }
    const auto pieces = client.BatchPiecePutStart(
        {{"piece", kMiB, {0, kMiB, "write"}}}, config);
    ASSERT_EQ(pieces.size(), 1u);
    ASSERT_FALSE(pieces.front());
    EXPECT_EQ(pieces.front().error(), ErrorCode::NOT_SUPPORTED);
    ExpectUsage("home", 0);
    ExpectUsage("other", 0);
    config.allowed_memory_segments.reset();
    config.preferred_segment = "home";
    auto soft = client.PutStart("one", {kMiB}, config);
    ASSERT_TRUE(soft);
    ExpectEndpoint(*soft, kHomeEndpoint);
    auto soft_batch = client.BatchPutStart({"two"}, {{kMiB}}, config);
    ASSERT_EQ(soft_batch.size(), 1u);
    ASSERT_TRUE(soft_batch[0]);
    ExpectEndpoint(*soft_batch[0], kHomeEndpoint);
}

class StrictFabricPlacement : public StrictPlacementRpc,
                              public ::testing::WithParamInterface<int> {};

TEST_P(StrictFabricPlacement, BatchUsesOnlyAllowedNamesInRequestedFabric) {
    ASSERT_NO_FATAL_FAILURE(Start());
    const std::string allowed_endpoint = "127.0.0.1:21003";
    ASSERT_NO_FATAL_FAILURE(
        Mount("allowed-a", 0x500000000, allowed_endpoint, "fabric-a"));
    ASSERT_NO_FATAL_FAILURE(
        Mount("allowed-b", 0x600000000, "127.0.0.1:21004", "fabric-b"));
    ASSERT_NO_FATAL_FAILURE(
        Mount("disallowed-a", 0x700000000, "127.0.0.1:21005", "fabric-a"));
    ReplicateConfig config;
    config.allowed_memory_segments =
        std::vector<std::string>{"allowed-b", "home", "allowed-a", "missing"};
    if (GetParam() == 0) {
        config.fabric_domain = "fabric-a";
    } else if (GetParam() == 1) {
        config.requester_placement =
            PhysicalPlacement{"fabric-a", "rack1", "tray1", 3, 0};
    } else {
        config.fabric_domain = "fabric-a";
        config.requester_self_id = "rack1.tray1#g3";
    }
    config.host_id = "home-host";
    config.prefer_alloc_in_same_node = true;
    config.preferred_segment = "disallowed-a";
    config.with_hard_pin = true;
    auto results =
        client.BatchPutStart({"first", "no-room", "last"},
                             {{12 * kMiB}, {8 * kMiB}, {kMiB}}, config);
    ASSERT_EQ(results.size(), 3u);
    ASSERT_TRUE(results[0]);
    ASSERT_FALSE(results[1]);
    EXPECT_EQ(results[1].error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_TRUE(results[2]);
    ExpectEndpoint(*results[0], allowed_endpoint);
    ExpectEndpoint(*results[2], allowed_endpoint);
    const auto completed = client.BatchPutEnd(
        {{"first", std::nullopt}, {"last", std::nullopt}}, ReplicaType::MEMORY);
    ASSERT_EQ(completed.size(), 2u);
    EXPECT_TRUE(completed[0]);
    EXPECT_TRUE(completed[1]);
    auto missing = client.GetReplicaList("no-room");
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
    ExpectUsage("allowed-a", 13 * kMiB);
    for (const auto* name : {"home", "other", "allowed-b", "disallowed-a"}) {
        ExpectUsage(name, 0);
    }

    // A nonempty allowlist with an empty fabric intersection cannot fall back
    // to a mounted segment in the requested domain.
    config.allowed_memory_segments =
        std::vector<std::string>{"allowed-b", "home"};
    auto empty = client.PutStart("empty-intersection", {kMiB}, config);
    ASSERT_FALSE(empty);
    EXPECT_EQ(empty.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ExpectUsage("disallowed-a", 0);

    // Ordinary physical requests must not gain incompatible host preferences.
    config.allowed_memory_segments.reset();
    config.preferred_segment = "allowed-a";
    auto ordinary = client.PutStart("ordinary", {kMiB}, config);
    ASSERT_TRUE(ordinary);
    ExpectEndpoint(*ordinary, allowed_endpoint);
}

INSTANTIATE_TEST_SUITE_P(RequestIdentity, StrictFabricPlacement,
                         ::testing::Values(0, 1, 2));

TEST_F(StrictPlacementRpc, LegacyStrictRequestExcludesAllowedMnnvlSegments) {
    ASSERT_NO_FATAL_FAILURE(Start());
    ASSERT_NO_FATAL_FAILURE(
        Mount("mnnvl", 0x500000000, "127.0.0.1:21003", "fabric-a"));
    ReplicateConfig config;
    config.allowed_memory_segments = std::vector<std::string>{"mnnvl", "home"};
    auto result = client.PutStart("legacy", {kMiB}, config);
    ASSERT_TRUE(result);
    ExpectEndpoint(*result, kHomeEndpoint);
    ExpectUsage("mnnvl", 0);
    config.allowed_memory_segments = std::vector<std::string>{"mnnvl"};
    auto empty = client.PutStart("no-legacy-segment", {kMiB}, config);
    ASSERT_FALSE(empty);
    EXPECT_EQ(empty.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ExpectUsage("other", 0);
}

TEST(StrictPlacementProxy, RejectsBeforeContactingAnUnversionedProxy) {
    DummyClient proxy;
    ReplicateConfig config;
    config.allowed_memory_segments = std::vector<std::string>{"home"};
    const int unsupported = toInt(ErrorCode::NOT_SUPPORTED);
    EXPECT_EQ(proxy.put("key", "value", config), unsupported);
    EXPECT_EQ(proxy.upsert("key", "value", config), unsupported);
    std::vector<CudaIpcWriteRequest> requests(2);
    const std::vector<int> expected(requests.size(), unsupported);
    EXPECT_EQ(proxy.batch_put_from_cuda_ipc(requests, config), expected);
    EXPECT_EQ(proxy.batch_upsert_from_cuda_ipc(requests, config), expected);
}

}  // namespace
}  // namespace mooncake
