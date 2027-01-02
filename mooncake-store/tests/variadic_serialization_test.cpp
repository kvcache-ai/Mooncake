// Mooncake's Release flags intentionally keep assertions enabled. Force the
// NDEBUG path that disables YLT type literals in production RPC builds.
#ifndef NDEBUG
#define NDEBUG
#endif

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <tuple>
#include <type_traits>
#include <vector>

#include "replica.h"
#include "types.h"

namespace mooncake {

// Frozen wire layout from main 813b6f6 (#4726), before the strict allowlist.
// Keep this independent of ReplicateConfig so extension-version collisions
// cannot pass a same-type round trip unnoticed.
struct SharedKvReplicateConfigV5 {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    size_t shared_nvme_kv_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    std::optional<uint64_t> soft_pin_ttl_ms{};
    bool with_hard_pin{false};
    std::vector<std::string> preferred_segments{};
    std::string preferred_segment{};
    std::vector<std::string> preferred_nof_segments{};
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id{};
    std::optional<std::vector<std::string>> group_ids{};
    struct_pack::compatible<std::vector<std::string>, 1> session_ids;
    struct_pack::compatible<std::vector<std::string>, 2> preferred_hca_names;
    struct_pack::compatible<std::vector<std::vector<std::string>>, 3>
        per_key_preferred_hca_names;
    struct_pack::compatible<std::vector<std::string>, 4> residency_affinity_ids;
    struct_pack::compatible<std::string, 5> requester_self_id;
    struct_pack::compatible<std::string, 5> fabric_domain;
    struct_pack::compatible<PhysicalPlacement, 5> requester_placement;
};

// Frozen layout after #5471 added per-key KV cache kinds.
struct KvKindReplicateConfigV6 {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    size_t shared_nvme_kv_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    std::optional<uint64_t> soft_pin_ttl_ms{};
    bool with_hard_pin{false};
    std::vector<std::string> preferred_segments{};
    std::string preferred_segment{};
    std::vector<std::string> preferred_nof_segments{};
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id{};
    std::optional<std::vector<std::string>> group_ids{};
    struct_pack::compatible<std::vector<std::string>, 1> session_ids;
    struct_pack::compatible<std::vector<std::string>, 2> preferred_hca_names;
    struct_pack::compatible<std::vector<std::vector<std::string>>, 3>
        per_key_preferred_hca_names;
    struct_pack::compatible<std::vector<std::string>, 4> residency_affinity_ids;
    struct_pack::compatible<std::string, 5> requester_self_id;
    struct_pack::compatible<std::string, 5> fabric_domain;
    struct_pack::compatible<PhysicalPlacement, 5> requester_placement;
    struct_pack::compatible<std::vector<KVCacheKind>, 6> kv_cache_kinds;
};

template <typename Config>
Config FabricConfig() {
    Config config;
    config.session_ids = std::vector<std::string>{"session-a"};
    config.preferred_hca_names = std::vector<std::string>{"mlx5_0"};
    config.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_1"}};
    config.residency_affinity_ids = std::vector<std::string>{"affinity-a"};
    config.requester_self_id = "rack1.tray1#g3";
    config.fabric_domain = "fabric-a";
    config.requester_placement =
        PhysicalPlacement{"fabric-a", "rack1", "tray1", 3, 0};
    return config;
}

template <typename Actual, typename Expected>
void ExpectFabricConfig(const Actual& actual, const Expected& expected) {
    EXPECT_EQ(actual.shared_nvme_kv_replica_num,
              expected.shared_nvme_kv_replica_num);
    EXPECT_EQ(actual.session_ids, expected.session_ids);
    EXPECT_EQ(actual.preferred_hca_names, expected.preferred_hca_names);
    EXPECT_EQ(actual.per_key_preferred_hca_names,
              expected.per_key_preferred_hca_names);
    EXPECT_EQ(actual.residency_affinity_ids, expected.residency_affinity_ids);
    EXPECT_EQ(actual.requester_self_id, expected.requester_self_id);
    EXPECT_EQ(actual.fabric_domain, expected.fabric_domain);
    EXPECT_EQ(actual.requester_placement, expected.requester_placement);
}

template <typename Destination, typename Source>
auto DecodeRpcConfig(const Source& config) {
    using RpcRequest =
        std::tuple<UUID, std::string, uint64_t, Destination, std::string>;
    auto wire =
        struct_pack::serialize(UUID{1, 2}, std::string("key"), uint64_t{4096},
                               config, std::string("default"));
    return struct_pack::deserialize<RpcRequest>(wire);
}

TEST(VariadicSerializationTest, FabricV5DecodesWithoutStrictAllowlist) {
    auto old = FabricConfig<SharedKvReplicateConfigV5>();
    old.shared_nvme_kv_replica_num = 1;
    auto decoded = DecodeRpcConfig<ReplicateConfig>(old);
    ASSERT_TRUE(decoded);
    const auto& actual = std::get<3>(*decoded);
    ExpectFabricConfig(actual, old);
    EXPECT_FALSE(actual.allowed_memory_segments);
}

TEST(VariadicSerializationTest, StrictExtensionPreservesFabricV5Fields) {
    auto config = FabricConfig<ReplicateConfig>();
    for (bool strict : {false, true}) {
        SCOPED_TRACE(strict);
        if (strict) {
            config.allowed_memory_segments = std::vector<std::string>{"home"};
        }
        auto old = DecodeRpcConfig<SharedKvReplicateConfigV5>(config);
        ASSERT_TRUE(old);
        ExpectFabricConfig(std::get<3>(*old), config);
        auto current = DecodeRpcConfig<ReplicateConfig>(config);
        ASSERT_TRUE(current);
        ExpectFabricConfig(std::get<3>(*current), config);
        EXPECT_EQ(std::get<3>(*current).allowed_memory_segments,
                  config.allowed_memory_segments);
    }
}

TEST(VariadicSerializationTest, StrictAllowlistPreservesV6CacheKinds) {
    auto v6 = FabricConfig<KvKindReplicateConfigV6>();
    v6.kv_cache_kinds = std::vector<KVCacheKind>{KVCacheKind::MAMBA};
    auto decoded = DecodeRpcConfig<ReplicateConfig>(v6);
    ASSERT_TRUE(decoded);
    auto& current = std::get<3>(*decoded);
    ExpectFabricConfig(current, v6);
    EXPECT_EQ(current.kv_cache_kinds, v6.kv_cache_kinds);
    EXPECT_FALSE(current.allowed_memory_segments);

    current.allowed_memory_segments = std::vector<std::string>{"home"};
    auto old = DecodeRpcConfig<KvKindReplicateConfigV6>(current);
    ASSERT_TRUE(old);
    ExpectFabricConfig(std::get<3>(*old), current);
    EXPECT_EQ(std::get<3>(*old).kv_cache_kinds, v6.kv_cache_kinds);

    auto round_trip = DecodeRpcConfig<ReplicateConfig>(current);
    ASSERT_TRUE(round_trip);
    EXPECT_EQ(std::get<3>(*round_trip).kv_cache_kinds, v6.kv_cache_kinds);
    EXPECT_EQ(std::get<3>(*round_trip).allowed_memory_segments,
              current.allowed_memory_segments);
}

TEST(VariadicSerializationTest, PreservesAllCompatibleFields) {
    static_assert(
        std::is_same_v<decltype(ReplicateConfig::prefix_positions),
                       struct_pack::compatible<std::vector<uint64_t>, 7>>);
    static_assert(
        std::is_same_v<decltype(ReplicateConfig::allowed_memory_segments),
                       struct_pack::compatible<std::vector<std::string>, 8>>);
    using RpcRequest =
        std::tuple<UUID, std::string, uint64_t, ReplicateConfig, std::string>;
    const auto round_trip = [](const ReplicateConfig& config) {
        auto wire = struct_pack::serialize(UUID{1, 2}, std::string("key"),
                                           uint64_t{4096}, config,
                                           std::string("default"));
        return struct_pack::deserialize<RpcRequest>(wire);
    };

    ReplicateConfig config;
    config.session_ids = std::vector<std::string>{"session-a"};
    config.preferred_hca_names = std::vector<std::string>{"mlx5_0"};
    config.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_1"}};
    config.residency_affinity_ids = std::vector<std::string>{"affinity-a"};
    config.prefix_positions = std::vector<uint64_t>{4096};
    config.allowed_memory_segments = std::vector<std::string>{"home"};
    auto decoded = round_trip(config);
    ASSERT_TRUE(decoded);
    const auto& actual = std::get<3>(*decoded);
    EXPECT_EQ(actual.session_ids, config.session_ids);
    EXPECT_EQ(actual.preferred_hca_names, config.preferred_hca_names);
    EXPECT_EQ(actual.per_key_preferred_hca_names,
              config.per_key_preferred_hca_names);
    EXPECT_EQ(actual.residency_affinity_ids, config.residency_affinity_ids);
    EXPECT_EQ(actual.prefix_positions, config.prefix_positions);
    EXPECT_EQ(actual.allowed_memory_segments, config.allowed_memory_segments);

    ReplicateConfig empty;
    empty.residency_affinity_ids = std::vector<std::string>{};
    auto empty_decoded = round_trip(empty);
    ASSERT_TRUE(empty_decoded);
    const auto& empty_actual = std::get<3>(*empty_decoded);
    EXPECT_FALSE(empty_actual.prefix_positions);
    EXPECT_FALSE(empty_actual.allowed_memory_segments);
    ASSERT_TRUE(empty_actual.residency_affinity_ids);
    EXPECT_TRUE(empty_actual.residency_affinity_ids->empty());
}

}  // namespace mooncake
