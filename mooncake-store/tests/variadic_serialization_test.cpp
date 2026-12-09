// Mooncake's Release flags intentionally keep assertions enabled. Force the
// NDEBUG path that disables YLT type literals in production RPC builds.
#ifndef NDEBUG
#define NDEBUG
#endif

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <tuple>
#include <vector>

#include "replica.h"
#include "types.h"

namespace mooncake {

TEST(VariadicSerializationTest, PreservesAllCompatibleFields) {
    using RpcRequest =
        std::tuple<UUID, std::string, uint64_t, ReplicateConfig, std::string>;
    const auto round_trip = [](const ReplicateConfig& config) {
        auto wire = struct_pack::serialize(UUID{1, 2}, std::string("key"),
                                           uint64_t{4096}, config,
                                           std::string("default"));
        return struct_pack::deserialize<RpcRequest>(wire);
    };

    ReplicateConfig config;
    config.preferred_hca_names = std::vector<std::string>{"mlx5_0"};
    config.key_hints = std::vector<KeyHints>{
        KeyHints{.session_id = "session-a",
                 .residency_affinity_id = "affinity-a",
                 .preferred_hca_names = std::vector<std::string>{"mlx5_1"}}};
    auto decoded = round_trip(config);
    ASSERT_TRUE(decoded);
    const auto& actual = std::get<3>(*decoded);
    EXPECT_EQ(actual.preferred_hca_names, config.preferred_hca_names);
    EXPECT_EQ(actual.key_hints, config.key_hints);

    ReplicateConfig empty;
    empty.key_hints = std::vector<KeyHints>{};
    auto empty_decoded = round_trip(empty);
    ASSERT_TRUE(empty_decoded);
    const auto& empty_actual = std::get<3>(*empty_decoded);
    ASSERT_TRUE(empty_actual.key_hints);
    EXPECT_TRUE(empty_actual.key_hints->empty());
}

}  // namespace mooncake
