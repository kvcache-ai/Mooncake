#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <cstdint>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "conductor/prefixindex/cache_layout.h"
#include "conductor/prefixindex/hash_strategy.h"
#include "conductor/prefixindex/prefix_indexer.h"
#include "prefix_indexer_test_peer.h"
#include "test_fixtures.h"

namespace {

using mooncake::conductor::common::PublisherKind;
using mooncake::conductor::prefixindex::BlockPresenceSnapshot;
using mooncake::conductor::prefixindex::CacheGroupLayout;
using mooncake::conductor::prefixindex::CacheHitResult;
using mooncake::conductor::prefixindex::CacheLayout;
using mooncake::conductor::prefixindex::ContextKey;
using mooncake::conductor::prefixindex::EngineClear;
using mooncake::conductor::prefixindex::EngineMutation;
using mooncake::conductor::prefixindex::EngineOwner;
using mooncake::conductor::prefixindex::EngineRegistration;
using mooncake::conductor::prefixindex::HashBlock;
using mooncake::conductor::prefixindex::HashProfile;
using mooncake::conductor::prefixindex::MatchPolicy;
using mooncake::conductor::prefixindex::PrefixCacheTable;
using mooncake::conductor::prefixindex::PrefixCacheTableSnapshot;
using mooncake::conductor::prefixindex::PrefixCacheTableTestPeer;
using mooncake::conductor::prefixindex::ProjectedPrefix;
using mooncake::conductor::prefixindex::RankCacheHitResult;
using mooncake::conductor::prefixindex::SharedClear;
using mooncake::conductor::prefixindex::SharedMutation;
using mooncake::conductor::prefixindex::SharedObjectOwner;
using mooncake::conductor::prefixindex::StorageTier;
using mooncake::conductor::prefixindex::TierSlotBitset;
using mooncake::conductor::prefixindex::VllmExtraKeyFormat;

constexpr char kRootDigest[] =
    "4e1195df020de59e0d65a33a4279f1183e7ae4e5d980e309f8b55adff2e61c3e";
constexpr char kPaddedSeedRootDigest[] =
    "8d912e4e62b3cc377b1d1c7a14ef61dffbdaa0990237035c05401c29414c4172";
constexpr char kPickleRootDigest[] =
    "1973e23848344dc43a988a9b478663803cfffe1243480253f9a3cf004b14aa7c";

ContextKey TestContext(int64_t block_size = 16) {
    return {.tenant_id = "tenant-a",
            .model_name = "model-a",
            .lora_name = "",
            .block_size = block_size};
}

HashProfile TestProfile() {
    return {.strategy = "vllm_v1",
            .algorithm = "sha256_cbor",
            .python_hash_seed = "0",
            .root_digest = kRootDigest,
            .index_projection = "low64_be"};
}

HashProfile PaddedSeedProfile() {
    return {.strategy = "vllm_v1",
            .algorithm = "sha256_cbor",
            .python_hash_seed = "00",
            .root_digest = kPaddedSeedRootDigest,
            .index_projection = "low64_be"};
}

HashProfile PickleProfile() {
    return {.strategy = "vllm_v1",
            .algorithm = "sha256",
            .python_hash_seed = "0",
            .root_digest = kPickleRootDigest,
            .index_projection = "low64_be"};
}

// SGLang chains carry no Python seed root, so the resolver pins an all-zero
// sentinel digest for the registration wire contract.
HashProfile SglangProfile() {
    return {.strategy = "sglang",
            .algorithm = "sha256_raw",
            .python_hash_seed = "0",
            .root_digest = std::string(64, '0'),
            .index_projection = "first64_be"};
}

// The bigram chains hash token pairs, so they carry one fewer logical position
// than the prompt has tokens.
HashProfile SglangBigramProfile() {
    return {.strategy = "sglang_bigram",
            .algorithm = "sha256_raw",
            .python_hash_seed = "0",
            .root_digest = std::string(64, '0'),
            .index_projection = "first64_be"};
}

EngineRegistration Registration(const std::string& instance_id = "instance-a",
                                int64_t dp_rank = 0,
                                PublisherKind kind = PublisherKind::kVllm) {
    const ContextKey context = TestContext();
    return {.context = context,
            .profile = TestProfile(),
            .instance_id = instance_id,
            .dp_rank = dp_rank,
            .effective_block_size = context.block_size,
            .cache_group = 0,
            .publisher_kind = kind};
}

EngineOwner DeviceOwner(const std::string& instance_id = "instance-a",
                        int64_t dp_rank = 0,
                        const std::string& stream = "stream-a") {
    return {.source_stream = stream,
            .instance_id = instance_id,
            .dp_rank = dp_rank};
}

SharedObjectOwner SharedOwner(const std::string& object_id = "object-a",
                              const std::string& stream = "pool-stream",
                              const std::string& backend = "backend-a") {
    return {
        .source_stream = stream, .backend_id = backend, .object_id = object_id};
}

ProjectedPrefix Prefix(uint64_t value) { return {.value = value}; }

RankCacheHitResult RankMatch(int64_t device, int64_t local, int64_t shared,
                             int64_t disk) {
    return {.device = device,
            .cpu_local = local,
            .cpu_share = shared,
            .disk = disk};
}

EngineMutation Device(const std::vector<ProjectedPrefix>& prefixes,
                      EngineOwner owner = DeviceOwner()) {
    const ContextKey context = TestContext();
    return {.context = context,
            .prefixes = prefixes,
            .owner = std::move(owner),
            .effective_block_size = context.block_size,
            .cache_group = 0};
}

SharedMutation Shared(const std::vector<ProjectedPrefix>& prefixes,
                      StorageTier tier,
                      SharedObjectOwner owner = SharedOwner()) {
    const ContextKey context = TestContext();
    return {.context = context,
            .prefixes = prefixes,
            .tier = tier,
            .owner = std::move(owner),
            .effective_block_size = context.block_size,
            .cache_group = 0};
}

EngineClear ClearFor(EngineOwner owner = DeviceOwner()) {
    const ContextKey context = TestContext();
    return {.context = context,
            .owner = std::move(owner),
            .effective_block_size = context.block_size,
            .cache_group = 0};
}

SharedClear ClearFor(SharedObjectOwner owner,
                     std::optional<StorageTier> tier = std::nullopt) {
    const ContextKey context = TestContext();
    return {.context = context,
            .owner = std::move(owner),
            .tier = tier,
            .effective_block_size = context.block_size,
            .cache_group = 0};
}

std::vector<int32_t> Tokens(size_t count) {
    std::vector<int32_t> tokens;
    tokens.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        tokens.push_back(static_cast<int32_t>(i + 1));
    }
    return tokens;
}

std::vector<ProjectedPrefix> Hashes(
    const std::vector<int32_t>& tokens,
    std::optional<std::string> cache_salt = std::nullopt) {
    std::string error;
    auto strategy = mooncake::conductor::prefixindex::CreateHashStrategy(
        TestProfile(), &error);
    EXPECT_TRUE(error.empty()) << error;
    if (!strategy) {
        return {};
    }

    std::vector<HashBlock> blocks;
    error = strategy->Compute(TestContext(), tokens, std::move(cache_salt),
                              &blocks);
    EXPECT_TRUE(error.empty()) << error;

    std::vector<ProjectedPrefix> prefixes;
    prefixes.reserve(blocks.size());
    for (const HashBlock& block : blocks) {
        prefixes.push_back(block.projected);
    }
    return prefixes;
}

std::vector<ProjectedPrefix> SglangHashes(const std::vector<int32_t>& tokens) {
    std::string error;
    auto strategy = mooncake::conductor::prefixindex::CreateHashStrategy(
        SglangProfile(), &error);
    EXPECT_TRUE(error.empty()) << error;
    if (!strategy) {
        return {};
    }

    std::vector<HashBlock> blocks;
    error = strategy->Compute(TestContext(), tokens, std::nullopt, &blocks);
    EXPECT_TRUE(error.empty()) << error;

    std::vector<ProjectedPrefix> prefixes;
    prefixes.reserve(blocks.size());
    for (const HashBlock& block : blocks) {
        prefixes.push_back(block.projected);
    }
    return prefixes;
}

std::vector<ProjectedPrefix> SglangBigramHashes(
    const std::vector<int32_t>& tokens) {
    std::string error;
    auto strategy = mooncake::conductor::prefixindex::CreateHashStrategy(
        SglangBigramProfile(), &error);
    EXPECT_TRUE(error.empty()) << error;
    if (!strategy) {
        return {};
    }

    std::vector<HashBlock> blocks;
    error = strategy->Compute(TestContext(), tokens, std::nullopt, &blocks);
    EXPECT_TRUE(error.empty()) << error;

    std::vector<ProjectedPrefix> prefixes;
    prefixes.reserve(blocks.size());
    for (const HashBlock& block : blocks) {
        prefixes.push_back(block.projected);
    }
    return prefixes;
}

void RegisterOrFail(PrefixCacheTable& table,
                    const EngineRegistration& registration) {
    const auto result = table.Register(registration);
    ASSERT_TRUE(result.error.empty()) << result.error;
}

BlockPresenceSnapshot Presence(const PrefixCacheTable& table,
                               ProjectedPrefix prefix) {
    const PrefixCacheTableSnapshot table_snapshot =
        PrefixCacheTableTestPeer::Snapshot(table);
    return table_snapshot.contexts.at(TestContext()).blocks.at(prefix);
}

// Independent oracle: scan each tier from the start over a frozen owner view.
// It intentionally does not share the production cursor or candidate masks.
std::map<std::string, CacheHitResult> ReferenceQuery(
    const PrefixCacheTable& table, const ContextKey& context,
    const std::vector<int32_t>& tokens,
    std::optional<std::string> filter = std::nullopt) {
    const auto snapshot = PrefixCacheTableTestPeer::Snapshot(table);
    const auto& state = snapshot.contexts.at(context);
    std::string error;
    auto strategy = mooncake::conductor::prefixindex::CreateHashStrategy(
        state.profile, &error);
    EXPECT_TRUE(error.empty());
    std::vector<HashBlock> blocks;
    EXPECT_TRUE(
        strategy->Compute(context, tokens, std::nullopt, &blocks).empty());
    const size_t logical_tokens = state.profile.strategy == "sglang_bigram"
                                      ? tokens.size() - 1
                                      : tokens.size();
    std::map<std::string, CacheHitResult> result;
    for (const auto& [instance, ranks] : state.instance_ranks) {
        if (filter && instance != *filter) continue;
        for (int64_t rank : ranks) {
            auto engine_matches = [&](const auto& owners) {
                return std::any_of(owners.begin(), owners.end(),
                                   [&](const EngineOwner& owner) {
                                       return owner.instance_id == instance &&
                                              owner.dp_rank == rank;
                                   });
            };
            std::array<int64_t, 4> lengths{};
            for (size_t tier = 0; tier < lengths.size(); ++tier) {
                size_t depth = 0;
                for (const auto& hash : blocks) {
                    const auto found = state.blocks.find(hash.projected);
                    if (found == state.blocks.end()) break;
                    const auto& owners = found->second;
                    bool present = engine_matches(owners.device_owners);
                    if (tier >= 1) {
                        present |= engine_matches(owners.cpu_local_owners);
                    }
                    if (tier >= 2) present |= !owners.cpu_share_owners.empty();
                    if (tier == 3) {
                        for (const auto& owner : owners.disk_owners) {
                            const auto* engine =
                                std::get_if<EngineOwner>(&owner);
                            present |=
                                !engine || (engine->instance_id == instance &&
                                            engine->dp_rank == rank);
                        }
                    }
                    if (!present) break;
                    ++depth;
                }
                lengths[tier] =
                    std::min(depth * static_cast<size_t>(context.block_size),
                             logical_tokens);
            }
            auto& hit = result[instance];
            const auto match =
                RankMatch(lengths[0], lengths[1], lengths[2], lengths[3]);
            hit.dp.emplace(rank, match.device);
            hit.rank_matches.emplace(rank, match);
            hit.device = std::max(hit.device, match.device);
            hit.cpu_local = std::max(hit.cpu_local, match.cpu_local);
            hit.cpu_share = std::max(hit.cpu_share, match.cpu_share);
            hit.disk = std::max(hit.disk, match.disk);
            hit.longest_match_tokens = hit.disk;
        }
    }
    return result;
}

TEST(Query, BatchedCandidatesMatchIndependentTierOracleAcrossSourceChanges) {
    std::mt19937 random(20261009);
    for (const auto& profile :
         {TestProfile(), SglangProfile(), SglangBigramProfile()}) {
        for (int iteration = 0; iteration < 24; ++iteration) {
            SCOPED_TRACE(profile.strategy + ":" + std::to_string(iteration));
            PrefixCacheTable table;
            const auto context = TestContext();
            const auto tokens = Tokens(97);
            std::string error;
            auto strategy =
                mooncake::conductor::prefixindex::CreateHashStrategy(profile,
                                                                     &error);
            ASSERT_TRUE(strategy) << error;
            std::vector<HashBlock> blocks;
            ASSERT_EQ(strategy->Compute(context, tokens, std::nullopt, &blocks),
                      "");
            for (int instance = 0; instance < 8; ++instance) {
                const std::string id = "instance-" + std::to_string(instance);
                for (int rank = 0; rank < 2; ++rank) {
                    auto registration = Registration(id, rank);
                    registration.profile = profile;
                    RegisterOrFail(table, registration);
                    for (int stream = 0; stream < 3; ++stream) {
                        for (const auto& block : blocks) {
                            auto mutation =
                                Device({block.projected},
                                       DeviceOwner(
                                           id, rank,
                                           "stream-" + std::to_string(stream)));
                            for (auto tier :
                                 {StorageTier::kDevice, StorageTier::kCpuLocal,
                                  StorageTier::kDisk}) {
                                if (random() % 3 == 0) continue;
                                mutation.tier = tier;
                                ASSERT_EQ(table.StoreEngine(mutation), "");
                            }
                        }
                    }
                }
            }
            for (const auto& block : blocks) {
                for (auto tier : {StorageTier::kCpuShare, StorageTier::kDisk}) {
                    if (random() % 2 != 0) {
                        ASSERT_EQ(
                            table.StoreShared(Shared({block.projected}, tier)),
                            "");
                    }
                }
            }
            auto check = [&] {
                const auto before = PrefixCacheTableTestPeer::Snapshot(table);
                EXPECT_EQ(table.Query(context, tokens),
                          ReferenceQuery(table, context, tokens));
                for (const auto& filter :
                     {"instance-0", "instance-4", "instance-7", "absent"}) {
                    EXPECT_EQ(
                        table.Query(context, tokens, std::nullopt, filter),
                        ReferenceQuery(table, context, tokens, filter));
                }
                EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), before);
            };
            check();
            auto clear = ClearFor(DeviceOwner("instance-0", 0, "stream-0"));
            clear.tier = std::nullopt;
            ASSERT_EQ(table.ClearEngine(clear), "");
            check();
            ASSERT_EQ(table.Unregister(context, "instance-7", 1), "");
            check();
        }
    }
}

TEST(Query, BatchedGlobalMissRetainsEveryRegisteredRank) {
    PrefixCacheTable table;
    for (int instance = 0; instance < 8; ++instance) {
        for (int rank = 0; rank < 2; ++rank) {
            RegisterOrFail(
                table,
                Registration("instance-" + std::to_string(instance), rank));
        }
    }
    for (const auto& tokens : {Tokens(97), std::vector<int32_t>{}}) {
        EXPECT_EQ(table.Query(TestContext(), tokens),
                  ReferenceQuery(table, TestContext(), tokens));
    }
}

TEST(Query, SmallSelectionAndSingleInstanceMultiRankMatchOracle) {
    std::mt19937 random(20261125);
    PrefixCacheTable table;
    const auto context = TestContext();
    const auto profile = SglangProfile();
    const auto tokens = Tokens(97);
    std::string error;
    auto strategy =
        mooncake::conductor::prefixindex::CreateHashStrategy(profile, &error);
    ASSERT_TRUE(strategy) << error;
    std::vector<HashBlock> blocks;
    ASSERT_EQ(strategy->Compute(context, tokens, std::nullopt, &blocks), "");

    // Register 4 instances x 1 rank first to exercise the small multi-instance
    // direct path, then expand to 10 instances x 4 ranks to exercise filtered
    // multi-rank queries across beginning/middle/end of the owner set.
    for (int instance = 0; instance < 4; ++instance) {
        const std::string id = "replica-" + std::to_string(instance);
        auto registration = Registration(id, 0);
        registration.profile = profile;
        RegisterOrFail(table, registration);
    }
    for (const auto& block : blocks) {
        ASSERT_EQ(table.StoreEngine(Device({block.projected},
                                           DeviceOwner("replica-0", 0, "s0"))),
                  "");
        ASSERT_EQ(table.StoreShared(
                      Shared({block.projected}, StorageTier::kCpuShare)),
                  "");
    }
    EXPECT_EQ(table.Query(context, tokens),
              ReferenceQuery(table, context, tokens));

    for (int instance = 0; instance < 10; ++instance) {
        const std::string id = "replica-" + std::to_string(instance);
        for (int rank = 0; rank < 4; ++rank) {
            if (instance < 4 && rank == 0) continue;
            auto registration = Registration(id, rank);
            registration.profile = profile;
            RegisterOrFail(table, registration);
        }
        for (int rank = 0; rank < 4; ++rank) {
            for (const auto& block : blocks) {
                if (random() % 4 == 0) continue;
                ASSERT_EQ(
                    table.StoreEngine(Device({block.projected},
                                             DeviceOwner(id, rank, "s-" + id))),
                    "");
            }
        }
    }
    EXPECT_EQ(table.Query(context, tokens),
              ReferenceQuery(table, context, tokens));
    for (const auto& filter : {"replica-0", "replica-5", "replica-9"}) {
        EXPECT_EQ(table.Query(context, tokens, std::nullopt, filter),
                  ReferenceQuery(table, context, tokens, filter));
    }
}

TEST(Query, SparseEngineOwnersWithManySharedCandidatesMatchOracle) {
    PrefixCacheTable table;
    const auto context = TestContext();
    const auto profile = SglangProfile();
    const auto tokens = Tokens(context.block_size);
    std::string error;
    auto strategy =
        mooncake::conductor::prefixindex::CreateHashStrategy(profile, &error);
    ASSERT_TRUE(strategy) << error;
    std::vector<HashBlock> blocks;
    ASSERT_EQ(strategy->Compute(context, tokens, std::nullopt, &blocks), "");
    ASSERT_EQ(blocks.size(), 1u);

    for (int instance = 0; instance < 64; ++instance) {
        auto registration =
            Registration("replica-" + std::to_string(instance), 0);
        registration.profile = profile;
        RegisterOrFail(table, registration);
    }
    ASSERT_EQ(table.StoreEngine(Device({blocks[0].projected},
                                       DeviceOwner("replica-0", 0, "s0"))),
              "");
    ASSERT_EQ(table.StoreShared(
                  Shared({blocks[0].projected}, StorageTier::kCpuShare)),
              "");
    EXPECT_EQ(table.Query(context, tokens),
              ReferenceQuery(table, context, tokens));
}

TEST(Registration, InvalidInputsDoNotCreateContextState) {
    std::vector<EngineRegistration> invalid;

    auto non_positive = Registration();
    non_positive.context.block_size = 0;
    non_positive.effective_block_size = 0;
    invalid.push_back(non_positive);

    auto mismatch = Registration();
    mismatch.effective_block_size = 8;
    invalid.push_back(mismatch);

    auto unsupported_group = Registration();
    unsupported_group.cache_group = 1;
    invalid.push_back(unsupported_group);

    auto empty_instance = Registration();
    empty_instance.instance_id.clear();
    invalid.push_back(empty_instance);

    auto negative_rank = Registration();
    negative_rank.dp_rank = -1;
    invalid.push_back(negative_rank);

    auto pool_publisher = Registration();
    pool_publisher.publisher_kind = PublisherKind::kMooncake;
    invalid.push_back(pool_publisher);

    auto malformed_profile = Registration();
    malformed_profile.profile.root_digest = "not-a-digest";
    invalid.push_back(malformed_profile);

    PrefixCacheTable table;
    for (const auto& registration : invalid) {
        SCOPED_TRACE(registration.instance_id);
        const auto validation =
            PrefixCacheTable::ValidateRegistration(registration);
        EXPECT_FALSE(validation.error.empty());
        const auto result = table.Register(registration);
        EXPECT_FALSE(result.error.empty());
        EXPECT_FALSE(result.inserted);
    }
    EXPECT_EQ(table.GetGlobalView().context_count, 0);
    EXPECT_TRUE(PrefixCacheTableTestPeer::Snapshot(table).contexts.empty());
}

// Registration rollback may discard only a context nothing else uses.
TEST(Registration, DiscardUnusedContextKeepsContextWithRegisteredEngine) {
    PrefixCacheTable table;
    const auto created = table.Register(Registration("instance-a"));
    ASSERT_TRUE(created.error.empty());
    EXPECT_TRUE(created.created_context);
    const auto joined = table.Register(Registration("instance-b"));
    ASSERT_TRUE(joined.error.empty());
    EXPECT_FALSE(joined.created_context);

    ASSERT_EQ(table.Unregister(TestContext(), "instance-a", 0), "");
    table.DiscardUnusedContext(TestContext());
    EXPECT_EQ(table.GetGlobalView().context_count, 1);

    ASSERT_EQ(table.Unregister(TestContext(), "instance-b", 0), "");
    table.DiscardUnusedContext(TestContext());
    EXPECT_EQ(table.GetGlobalView().context_count, 0);
}

// A writer that loaded ContextState before a discard must not resurrect it.
TEST(Registration, DiscardUnusedContextRejectsDetachedStoreShared) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a"));
    const auto state =
        PrefixCacheTableTestPeer::LoadContextState(table, TestContext());
    ASSERT_TRUE(state);
    ASSERT_EQ(table.Unregister(TestContext(), "instance-a", 0), "");
    table.DiscardUnusedContext(TestContext());
    EXPECT_EQ(table.GetGlobalView().context_count, 0);

    const auto mutation = Shared({Prefix(42)}, StorageTier::kCpuShare);
    EXPECT_EQ(
        PrefixCacheTableTestPeer::StoreSharedWithState(table, state, mutation),
        "ContextKey is not registered");
    EXPECT_EQ(table.StoreShared(mutation), "ContextKey is not registered");
}

// Detached ContextState pointers held across DiscardUnusedContext must not be
// mutated, validated as live, queried, or reported in GlobalView (#7069).
TEST(Registration, DiscardUnusedContextGuardsDetachedOperations) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a"));
    const auto state =
        PrefixCacheTableTestPeer::LoadContextState(table, TestContext());
    ASSERT_TRUE(state);
    ASSERT_EQ(table.Unregister(TestContext(), "instance-a", 0), "");
    table.DiscardUnusedContext(TestContext());
    ASSERT_EQ(table.GetGlobalView().context_count, 0);

    EXPECT_FALSE(PrefixCacheTableTestPeer::RegisterWithState(
                     table, state, Registration("instance-b"))
                     .has_value());
    EXPECT_TRUE(state->instance_ranks.empty());

    EXPECT_FALSE(PrefixCacheTableTestPeer::BindLayoutWithState(
                     table, state, TestProfile(), nullptr)
                     .has_value());

    EXPECT_EQ(PrefixCacheTableTestPeer::ValidateProfileBindingWithState(
                  table, state, TestProfile()),
              "ContextKey is not registered");
    EXPECT_EQ(PrefixCacheTableTestPeer::StoreEngineWithState(
                  table, state, Device({Prefix(7)}, DeviceOwner("instance-a"))),
              "ContextKey is not registered");
    EXPECT_TRUE(state->blocks.empty());

    const std::vector<int32_t> tokens{1, 2, 3, 4};
    EXPECT_TRUE(PrefixCacheTableTestPeer::QueryWithState(table, state,
                                                         TestContext(), tokens)
                    .empty());

    const auto global_view =
        PrefixCacheTableTestPeer::BuildGlobalView({{TestContext(), state}});
    EXPECT_EQ(global_view.context_count, 0);
    EXPECT_TRUE(global_view.contexts.empty());
}

TEST(Registration, ConcurrentRegisterAndDiscardNeverLosesRegistration) {
    constexpr int kRounds = 2000;
    for (int round = 0; round < kRounds; ++round) {
        PrefixCacheTable table;
        RegisterOrFail(table, Registration("instance-a"));
        ASSERT_EQ(table.Unregister(TestContext(), "instance-a", 0), "");

        std::barrier sync(2);
        mooncake::conductor::prefixindex::RegistrationResult reg_result;
        std::thread discarder([&] {
            sync.arrive_and_wait();
            table.DiscardUnusedContext(TestContext());
        });
        std::thread registrar([&] {
            sync.arrive_and_wait();
            reg_result = table.Register(Registration("instance-b"));
        });
        discarder.join();
        registrar.join();

        ASSERT_EQ(reg_result.error, "") << "round=" << round;
        ASSERT_TRUE(reg_result.inserted) << "round=" << round;
        const auto view = table.GetGlobalView();
        ASSERT_EQ(view.context_count, 1)
            << "lost registration at round=" << round;
        ASSERT_EQ(view.contexts.size(), 1u);
        ASSERT_TRUE(view.contexts[0].instance_ranks.contains("instance-b"))
            << "round=" << round;
    }
}

TEST(Registration, ForgedSeedRootPairIsRejectedWithoutMutation) {
    PrefixCacheTable table;
    auto forged = Registration();
    forged.profile.root_digest = kPaddedSeedRootDigest;

    const auto validation = PrefixCacheTable::ValidateRegistration(forged);
    EXPECT_NE(validation.error.find("does not match"), std::string::npos);
    const auto rejected = table.Register(forged);
    EXPECT_NE(rejected.error.find("does not match"), std::string::npos);
    EXPECT_FALSE(rejected.inserted);
    EXPECT_TRUE(PrefixCacheTableTestPeer::Snapshot(table).contexts.empty());

    RegisterOrFail(table, Registration());
    const auto registered = PrefixCacheTableTestPeer::Snapshot(table);
    EXPECT_NE(table.ValidateProfileBinding(TestContext(), forged.profile)
                  .find("does not match"),
              std::string::npos);
    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), registered);

    forged.instance_id = "instance-b";
    const auto conflicting = table.Register(forged);
    EXPECT_NE(conflicting.error.find("does not match"), std::string::npos);
    EXPECT_FALSE(conflicting.inserted);
    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), registered);
}

// Issue #5903: a vLLM >= v0.31 publisher indexes block hashes computed over
// tagged extra keys.  A tagged context must recompute the same chain at query
// time, so salted queries match the full prefix.
TEST(Registration, TaggedFormatMatchesVllmSaltedBlockHashes) {
    PrefixCacheTable table;
    EngineRegistration registration = Registration();
    registration.context = TestContext(4);
    registration.effective_block_size = 4;
    registration.profile = PickleProfile();
    registration.extra_key_format = VllmExtraKeyFormat::kTagged;
    RegisterOrFail(table, registration);

    // The block hashes vLLM 0.31.0rc3+ publishes for this request, pinned in
    // the sha256 golden fixture.
    const Json::Value fixture = mooncake::conductor::test::LoadJsonFixture(
        "hash_golden_vectors_sha256.json");
    const Json::Value* salted = nullptr;
    for (const auto& test_case : fixture["cases"]) {
        if (test_case["name"].asString() == "salt_first_block_only") {
            salted = &test_case;
        }
    }
    ASSERT_NE(salted, nullptr);
    ASSERT_EQ((*salted)["cache_salt"].asString(), "tenant-salt");
    std::vector<ProjectedPrefix> published;
    for (const auto& block : (*salted)["expected_tagged"]) {
        published.push_back(ProjectedPrefix{
            mooncake::conductor::test::ParseU64(block["projected_decimal"])});
    }
    ASSERT_EQ(published.size(), 2u);

    EngineMutation mutation = Device(published);
    mutation.context = registration.context;
    mutation.effective_block_size = 4;
    ASSERT_EQ(table.StoreEngine(mutation), "");

    const std::vector<int32_t> tokens{1, 2, 3, 4, 5, 6, 7, 8};
    const auto salted_hits =
        table.Query(registration.context, tokens, std::string("tenant-salt"));
    ASSERT_TRUE(salted_hits.contains("instance-a"));
    EXPECT_EQ(salted_hits.at("instance-a").longest_match_tokens, 8);

    // A different salt must not reuse the tenant's cache.
    const auto other_salt =
        table.Query(registration.context, tokens, std::string("other-salt"));
    if (other_salt.contains("instance-a")) {
        EXPECT_EQ(other_salt.at("instance-a").longest_match_tokens, 0);
    }
}

// Block hashes vLLM publishes for a golden lookahead case.
std::vector<ProjectedPrefix> LookaheadHashes(const std::string& name) {
    const Json::Value fixture =
        mooncake::conductor::test::LoadJsonFixture("hash_golden_vectors.json");
    std::vector<ProjectedPrefix> prefixes;
    for (const auto& test_case : fixture["lookahead_cases"]) {
        if (test_case["name"].asString() != name) continue;
        for (const auto& block : test_case["expected"]) {
            prefixes.push_back(Prefix(mooncake::conductor::test::ParseU64(
                block["projected_decimal"])));
        }
    }
    EXPECT_FALSE(prefixes.empty()) << name;
    return prefixes;
}

EngineRegistration FourTokenRegistration(const std::string& instance_id) {
    auto registration = Registration(instance_id);
    registration.context = TestContext(4);
    registration.effective_block_size = 4;
    return registration;
}

EngineMutation FourTokenDevice(const std::vector<ProjectedPrefix>& prefixes,
                               const std::string& instance_id,
                               size_t hash_lookahead_tokens) {
    auto mutation = Device(prefixes, DeviceOwner(instance_id));
    mutation.context = TestContext(4);
    mutation.effective_block_size = 4;
    mutation.hash_lookahead_tokens = hash_lookahead_tokens;
    return mutation;
}

// Engines with and without an EAGLE or MTP drafter hash the same prompt
// differently, and may serve the same model side by side.
TEST(Lookahead, EachInstanceMatchesItsOwnHashes) {
    PrefixCacheTable table;
    std::string error;
    const auto strategy = mooncake::conductor::prefixindex::CreateHashStrategy(
        TestProfile(), &error);
    ASSERT_NE(strategy, nullptr) << error;
    std::vector<HashBlock> blocks;
    ASSERT_EQ(strategy->Compute(TestContext(4), Tokens(13), {}, &blocks), "");
    std::vector<ProjectedPrefix> plain;
    for (const auto& block : blocks) plain.push_back(block.projected);
    const auto hashes = LookaheadHashes("one_token");

    RegisterOrFail(table, FourTokenRegistration("plain"));
    RegisterOrFail(table, FourTokenRegistration("mtp"));
    ASSERT_EQ(table.StoreEngine(FourTokenDevice(plain, "plain", 0)), "");
    ASSERT_EQ(table.StoreEngine(FourTokenDevice(hashes, "mtp", 1)), "");

    const auto hits = table.Query(TestContext(4), Tokens(13));
    ASSERT_EQ(hits.size(), 2u);
    EXPECT_EQ(hits.at("plain").device, 12);
    EXPECT_EQ(hits.at("mtp").device, 12);
    // The last block's hash needs a token this prompt does not have.
    const auto shorter = table.Query(TestContext(4), Tokens(12));
    EXPECT_EQ(shorter.at("plain").device, 12);
    EXPECT_EQ(shorter.at("mtp").device, 8);
    const auto filtered =
        table.Query(TestContext(4), Tokens(13), std::nullopt, "mtp");
    ASSERT_EQ(filtered.size(), 1u);
    EXPECT_EQ(filtered.at("mtp").device, 12);

    // The Mooncake Store names shared blocks by the same hashes.
    ASSERT_EQ(table.RemoveEngine(FourTokenDevice(hashes, "mtp", 0)), "");
    auto shared = Shared(hashes, StorageTier::kCpuShare);
    shared.context = TestContext(4);
    shared.effective_block_size = 4;
    ASSERT_EQ(table.StoreShared(shared), "");
    const auto shared_hits = table.Query(TestContext(4), Tokens(13));
    EXPECT_EQ(shared_hits.at("mtp").device, 0);
    EXPECT_EQ(shared_hits.at("mtp").cpu_share, 12);
}

TEST(Lookahead, SharedHitsStayWithLookaheadGroupAfterSlotReuse) {
    PrefixCacheTable table;
    auto registration = FourTokenRegistration("mtp");
    RegisterOrFail(table, registration);
    registration.dp_rank = 7;
    RegisterOrFail(table, registration);
    RegisterOrFail(table, FourTokenRegistration("eagle"));
    const auto hashes = LookaheadHashes("one_token");
    ASSERT_EQ(table.StoreEngine(FourTokenDevice(hashes, "mtp", 1)), "");
    ASSERT_EQ(table.StoreEngine(
                  FourTokenDevice(LookaheadHashes("three_tokens"), "eagle", 3)),
              "");
    auto shared = Shared(hashes, StorageTier::kCpuShare);
    shared.context = TestContext(4);
    shared.effective_block_size = 4;
    ASSERT_EQ(table.StoreShared(shared), "");

    // Rank 7 keeps the learned lookahead. The new engine in rank 0's old
    // slot has no lookahead and cannot use the same shared blocks.
    ASSERT_EQ(table.Unregister(TestContext(4), "mtp", 0), "");
    RegisterOrFail(table, FourTokenRegistration("plain"));
    const auto hits = table.Query(TestContext(4), Tokens(13));
    ASSERT_EQ(hits.size(), 3u);
    EXPECT_EQ(hits.at("plain").longest_match_tokens, 0);
    ASSERT_EQ(hits.at("mtp").rank_matches.size(), 1u);
    EXPECT_EQ(hits.at("mtp").rank_matches.at(7).cpu_share, 12);
    EXPECT_EQ(hits.at("eagle").device, 8);
}

TEST(Lookahead, OnlyDeviceBlocksShowThatAnEngineHasNone) {
    PrefixCacheTable table;
    RegisterOrFail(table, FourTokenRegistration("engine"));
    const auto hashes = LookaheadHashes("one_token");
    const auto matched = [&] {
        return table.Query(TestContext(4), Tokens(13)).at("engine").device;
    };
    ASSERT_EQ(table.StoreEngine(FourTokenDevice(hashes, "engine", 1)), "");
    EXPECT_EQ(matched(), 12);
    // LMCacheConnectorV1 announces CPU blocks without lookahead_token_ids.
    auto connector = FourTokenDevice({Prefix(1)}, "engine", 0);
    connector.tier = StorageTier::kCpuLocal;
    ASSERT_EQ(table.StoreEngine(connector), "");
    // vLLM sends device events without blocks if all of them are skipped.
    ASSERT_EQ(table.StoreEngine(FourTokenDevice({}, "engine", 0)), "");
    EXPECT_EQ(matched(), 12);
    // The engine restarted without a drafter.
    ASSERT_EQ(table.StoreEngine(FourTokenDevice({Prefix(2)}, "engine", 0)), "");
    EXPECT_EQ(matched(), 0);

    ASSERT_EQ(table.Unregister(TestContext(4), "engine", 0), "");
    EXPECT_TRUE(PrefixCacheTableTestPeer::Snapshot(table)
                    .contexts.at(TestContext(4))
                    .instance_lookahead.empty());
}

TEST(Registration, ExtraKeyFormatConflictIsRejectedWithoutMutation) {
    PrefixCacheTable table;
    // A Mooncake publisher may bind the context before any engine does.
    ASSERT_EQ(table.BindLayout(TestContext(), TestProfile(), nullptr), "");
    EngineRegistration tagged = Registration("instance-a");
    tagged.extra_key_format = VllmExtraKeyFormat::kTagged;
    RegisterOrFail(table, tagged);
    const auto registered = PrefixCacheTableTestPeer::Snapshot(table);

    EngineRegistration untagged = Registration("instance-b");
    untagged.extra_key_format = VllmExtraKeyFormat::kUntagged;
    const auto rejected = table.Register(untagged);
    EXPECT_NE(rejected.error.find("extra-key format"), std::string::npos)
        << rejected.error;
    EXPECT_FALSE(rejected.inserted);
    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), registered);

    // Without a detected version an engine joins with the context's format.
    RegisterOrFail(table, Registration("instance-c"));
    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table)
                  .contexts.at(TestContext())
                  .extra_key_format,
              VllmExtraKeyFormat::kTagged);
}

TEST(Registration, SglangSeedVariantsShareContextAndBinding) {
    for (const auto& profile : {SglangProfile(), SglangBigramProfile()}) {
        PrefixCacheTable table;
        auto first = Registration();
        first.profile = profile;
        first.publisher_kind = PublisherKind::kSglang;
        ASSERT_TRUE(table.Register(first).error.empty());
        auto second = Registration("instance-b", 1);
        second.profile = profile;
        second.publisher_kind = PublisherKind::kSglang;
        second.profile.python_hash_seed = "different-unused-seed";
        ASSERT_TRUE(table.Register(second).error.empty());
        EXPECT_TRUE(table.ValidateProfileBinding(TestContext(), second.profile)
                        .empty());
        auto snapshot = PrefixCacheTableTestPeer::Snapshot(table);
        EXPECT_EQ(snapshot.contexts.size(), 1u);
        EXPECT_EQ(snapshot.contexts.at(TestContext()).instance_ranks.size(),
                  2u);
        auto conflict = second;
        conflict.profile.root_digest = std::string(64, '1');
        EXPECT_FALSE(table.Register(conflict).error.empty());
        EXPECT_FALSE(
            table.ValidateProfileBinding(TestContext(), conflict.profile)
                .empty());
        EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), snapshot);
    }
}

TEST(Registration, TracksEveryInstanceAndRankIdempotently) {
    PrefixCacheTable table;

    auto first = table.Register(Registration("instance-a", 0));
    ASSERT_TRUE(first.error.empty()) << first.error;
    EXPECT_TRUE(first.inserted);

    auto duplicate = table.Register(Registration("instance-a", 0));
    ASSERT_TRUE(duplicate.error.empty()) << duplicate.error;
    EXPECT_FALSE(duplicate.inserted);

    auto omitted_group = Registration("instance-a", 0);
    omitted_group.cache_group.reset();
    auto omitted_duplicate = table.Register(omitted_group);
    ASSERT_TRUE(omitted_duplicate.error.empty()) << omitted_duplicate.error;
    EXPECT_FALSE(omitted_duplicate.inserted);

    auto second_rank = table.Register(Registration("instance-a", 2));
    ASSERT_TRUE(second_rank.error.empty()) << second_rank.error;
    EXPECT_TRUE(second_rank.inserted);

    auto second_instance = table.Register(Registration("instance-b", 1));
    ASSERT_TRUE(second_instance.error.empty()) << second_instance.error;
    EXPECT_TRUE(second_instance.inserted);

    const auto snapshot = PrefixCacheTableTestPeer::Snapshot(table);
    ASSERT_EQ(snapshot.contexts.size(), 1u);
    const auto& state = snapshot.contexts.at(TestContext());
    EXPECT_EQ(state.profile, TestProfile());
    EXPECT_EQ(state.instance_ranks.at("instance-a"), (std::set<int64_t>{0, 2}));
    EXPECT_EQ(state.instance_ranks.at("instance-b"), (std::set<int64_t>{1}));
    EXPECT_EQ(state.instance_publishers.at("instance-a").at(0),
              PublisherKind::kVllm);
    EXPECT_EQ(state.instance_publishers.at("instance-a").at(2),
              PublisherKind::kVllm);
    EXPECT_EQ(state.instance_publishers.at("instance-b").at(1),
              PublisherKind::kVllm);
    EXPECT_TRUE(state.blocks.empty());
}

TEST(Registration, PublisherKindConflictPreservesStateAndUnregisterRemovesIt) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a", 0));
    const auto before = PrefixCacheTableTestPeer::Snapshot(table);
    const auto conflict =
        table.Register(Registration("instance-a", 0, PublisherKind::kSglang));
    EXPECT_FALSE(conflict.inserted);
    EXPECT_NE(conflict.error.find("publisher kind"), std::string::npos);
    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), before);

    ASSERT_EQ(table.Unregister(TestContext(), "instance-a", 0), "");
    EXPECT_TRUE(PrefixCacheTableTestPeer::Snapshot(table)
                    .contexts.at(TestContext())
                    .instance_publishers.empty());
    auto replacement =
        table.Register(Registration("instance-a", 0, PublisherKind::kSglang));
    EXPECT_TRUE(replacement.error.empty());
    EXPECT_TRUE(replacement.inserted);
}

TEST(Registration, ConflictingProfilePreservesCompleteState) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    ASSERT_EQ(table.StoreEngine(Device({Prefix(1)})), "");
    const auto before = PrefixCacheTableTestPeer::Snapshot(table);

    auto conflicting = Registration("instance-b", 1);
    conflicting.profile = PaddedSeedProfile();
    const auto result = table.Register(conflicting);

    EXPECT_FALSE(result.error.empty());
    EXPECT_FALSE(result.inserted);
    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), before);
}

TEST(Registration, ProfileBindingValidationIsExactAndLookupOnly) {
    PrefixCacheTable table;
    const auto empty_before = PrefixCacheTableTestPeer::Snapshot(table);

    EXPECT_FALSE(
        table.ValidateProfileBinding(TestContext(), TestProfile()).empty());
    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), empty_before);

    RegisterOrFail(table, Registration());
    const auto registered = PrefixCacheTableTestPeer::Snapshot(table);
    EXPECT_EQ(table.ValidateProfileBinding(TestContext(), TestProfile()), "");

    const HashProfile conflict = PaddedSeedProfile();
    EXPECT_FALSE(table.ValidateProfileBinding(TestContext(), conflict).empty());
    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), registered);
}

TEST(Registration, MixedAlgorithmsUnderOneContextAreRejected) {
    // The resolved profile is immutable per ContextKey: the same seed under
    // the other supported algorithm is still a conflict, in both orders.
    {
        PrefixCacheTable table;
        RegisterOrFail(table, Registration());
        const auto before = PrefixCacheTableTestPeer::Snapshot(table);

        auto conflicting = Registration("instance-b", 1);
        conflicting.profile = PickleProfile();
        const auto result = table.Register(conflicting);
        EXPECT_FALSE(result.error.empty());
        EXPECT_FALSE(result.inserted);
        EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), before);

        EXPECT_FALSE(
            table.ValidateProfileBinding(TestContext(), PickleProfile())
                .empty());
        EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), before);
    }
    {
        PrefixCacheTable table;
        auto pickle_registration = Registration();
        pickle_registration.profile = PickleProfile();
        RegisterOrFail(table, pickle_registration);
        const auto before = PrefixCacheTableTestPeer::Snapshot(table);
        EXPECT_EQ(table.ValidateProfileBinding(TestContext(), PickleProfile()),
                  "");

        auto conflicting = Registration("instance-b", 1);
        const auto result = table.Register(conflicting);
        EXPECT_FALSE(result.error.empty());
        EXPECT_FALSE(result.inserted);
        EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), before);
    }
}

TEST(Mutations, StoreRequiresKnownContextAndRegisteredDeviceRank) {
    PrefixCacheTable table;
    const auto device = Device({Prefix(1)});
    const auto shared = Shared({Prefix(1)}, StorageTier::kCpuShare);

    EXPECT_FALSE(table.StoreEngine(device).empty());
    EXPECT_FALSE(table.StoreShared(shared).empty());
    EXPECT_EQ(table.GetGlobalView().context_count, 0);

    RegisterOrFail(table, Registration("instance-a", 1));
    EXPECT_FALSE(table.StoreEngine(device).empty());
    EXPECT_TRUE(PrefixCacheTableTestPeer::Snapshot(table)
                    .contexts.at(TestContext())
                    .blocks.empty());
}

TEST(Mutations, InvalidGroupTierAndOwnersPreserveState) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    ASSERT_EQ(table.StoreEngine(Device({Prefix(1)})), "");
    const auto before = PrefixCacheTableTestPeer::Snapshot(table);

    auto bad_group = Device({Prefix(2)});
    bad_group.cache_group = 3;
    EXPECT_FALSE(table.StoreEngine(bad_group).empty());

    auto bad_owner = Device({Prefix(2)});
    bad_owner.owner.source_stream.clear();
    EXPECT_FALSE(table.StoreEngine(bad_owner).empty());

    auto bad_tier = Shared({Prefix(2)}, StorageTier::kDevice);
    EXPECT_FALSE(table.StoreShared(bad_tier).empty());

    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), before);
}

TEST(Mutations, DuplicateDeviceStoreAndRemoveAreIdempotent) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const ProjectedPrefix prefix = Prefix(7);
    const auto mutation = Device({prefix});

    ASSERT_EQ(table.StoreEngine(mutation), "");
    ASSERT_EQ(table.StoreEngine(mutation), "");
    EXPECT_EQ(Presence(table, prefix).device_owners,
              (std::set<EngineOwner>{DeviceOwner()}));

    auto absent_owner =
        Device({prefix}, DeviceOwner("instance-b", 0, "stream-b"));
    ASSERT_EQ(table.RemoveEngine(absent_owner), "");
    EXPECT_EQ(Presence(table, prefix).device_owners,
              (std::set<EngineOwner>{DeviceOwner()}));

    ASSERT_EQ(table.RemoveEngine(mutation), "");
    ASSERT_EQ(table.RemoveEngine(mutation), "");
    EXPECT_TRUE(PrefixCacheTableTestPeer::Snapshot(table)
                    .contexts.at(TestContext())
                    .blocks.empty());
}

TEST(Mutations, CollidingSharedOwnersRemainIndependentlyRemovable) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const ProjectedPrefix collision = Prefix(0x123456789abcdef0ULL);
    const SharedObjectOwner first = SharedOwner("object-a");
    const SharedObjectOwner second = SharedOwner("object-b");

    ASSERT_EQ(
        table.StoreShared(Shared({collision}, StorageTier::kCpuShare, first)),
        "");
    ASSERT_EQ(
        table.StoreShared(Shared({collision}, StorageTier::kCpuShare, second)),
        "");
    ASSERT_EQ(
        table.StoreShared(Shared({collision}, StorageTier::kCpuShare, first)),
        "");
    EXPECT_EQ(Presence(table, collision).cpu_share_owners,
              (std::set<SharedObjectOwner>{first, second}));

    ASSERT_EQ(
        table.RemoveShared(Shared({collision}, StorageTier::kCpuShare, first)),
        "");
    EXPECT_EQ(Presence(table, collision).cpu_share_owners,
              (std::set<SharedObjectOwner>{second}));

    ASSERT_EQ(
        table.RemoveShared(Shared({collision}, StorageTier::kCpuShare, second)),
        "");
    EXPECT_TRUE(PrefixCacheTableTestPeer::Snapshot(table)
                    .contexts.at(TestContext())
                    .blocks.empty());
}

TEST(Mutations, BlockLivesUntilEveryTierOwnerSetIsEmpty) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const ProjectedPrefix prefix = Prefix(11);
    const auto device = Device({prefix});
    const auto cpu =
        Shared({prefix}, StorageTier::kCpuShare, SharedOwner("cpu"));
    const auto disk = Shared({prefix}, StorageTier::kDisk, SharedOwner("disk"));

    ASSERT_EQ(table.StoreEngine(device), "");
    ASSERT_EQ(table.StoreShared(cpu), "");
    ASSERT_EQ(table.StoreShared(disk), "");
    ASSERT_EQ(table.RemoveEngine(device), "");
    EXPECT_TRUE(Presence(table, prefix).device_owners.empty());
    EXPECT_FALSE(Presence(table, prefix).cpu_share_owners.empty());
    EXPECT_FALSE(Presence(table, prefix).disk_owners.empty());

    ASSERT_EQ(table.RemoveShared(cpu), "");
    EXPECT_TRUE(Presence(table, prefix).cpu_share_owners.empty());
    EXPECT_FALSE(Presence(table, prefix).disk_owners.empty());

    ASSERT_EQ(table.RemoveShared(disk), "");
    EXPECT_TRUE(PrefixCacheTableTestPeer::Snapshot(table)
                    .contexts.at(TestContext())
                    .blocks.empty());
}

TEST(Mutations, DeviceAndSharedClearAreExactlyOwnerScoped) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a", 0));
    RegisterOrFail(table, Registration("instance-b", 1));
    const ProjectedPrefix prefix = Prefix(21);
    const EngineOwner engine_a = DeviceOwner("instance-a", 0, "stream-a");
    const EngineOwner engine_a_other_stream =
        DeviceOwner("instance-a", 0, "stream-a-other");
    const EngineOwner engine_b = DeviceOwner("instance-b", 1, "stream-b");
    const SharedObjectOwner shared_a = SharedOwner("object-a");
    const SharedObjectOwner shared_b = SharedOwner("object-b");

    ASSERT_EQ(table.StoreEngine(Device({prefix}, engine_a)), "");
    ASSERT_EQ(table.StoreEngine(Device({prefix}, engine_a_other_stream)), "");
    ASSERT_EQ(table.StoreEngine(Device({prefix}, engine_b)), "");
    ASSERT_EQ(
        table.StoreShared(Shared({prefix}, StorageTier::kCpuShare, shared_a)),
        "");
    ASSERT_EQ(table.StoreShared(Shared({prefix}, StorageTier::kDisk, shared_a)),
              "");
    ASSERT_EQ(
        table.StoreShared(Shared({prefix}, StorageTier::kCpuShare, shared_b)),
        "");

    ASSERT_EQ(table.ClearEngine(ClearFor(engine_a)), "");
    EXPECT_EQ(Presence(table, prefix).device_owners,
              (std::set<EngineOwner>{engine_a_other_stream, engine_b}));
    EXPECT_EQ(Presence(table, prefix).cpu_share_owners,
              (std::set<SharedObjectOwner>{shared_a, shared_b}));

    ASSERT_EQ(table.ClearShared(ClearFor(shared_a, StorageTier::kCpuShare)),
              "");
    EXPECT_EQ(Presence(table, prefix).cpu_share_owners,
              (std::set<SharedObjectOwner>{shared_b}));
    EXPECT_EQ(
        Presence(table, prefix).disk_owners,
        (std::set<mooncake::conductor::prefixindex::TierOwner>{shared_a}));
    EXPECT_EQ(Presence(table, prefix).device_owners,
              (std::set<EngineOwner>{engine_a_other_stream, engine_b}));

    ASSERT_EQ(table.ClearShared(ClearFor(shared_a)), "");
    EXPECT_TRUE(Presence(table, prefix).disk_owners.empty());
    EXPECT_EQ(Presence(table, prefix).device_owners,
              (std::set<EngineOwner>{engine_a_other_stream, engine_b}));
}

TEST(Mutations, UnknownRemoveClearAndUnregisterNeverCreateState) {
    PrefixCacheTable table;
    const ContextKey context = TestContext();

    EXPECT_EQ(table.RemoveEngine(Device({Prefix(1)})), "");
    EXPECT_EQ(table.ClearEngine(ClearFor()), "");
    EXPECT_EQ(table.RemoveShared(Shared({Prefix(1)}, StorageTier::kCpuShare)),
              "");
    EXPECT_EQ(table.ClearShared(ClearFor(SharedOwner())), "");
    EXPECT_EQ(table.Unregister(context, "instance-a", 0), "");

    EXPECT_FALSE(PrefixCacheTableTestPeer::ContextExists(table, context));
    EXPECT_TRUE(PrefixCacheTableTestPeer::Snapshot(table).contexts.empty());
}

TEST(Unregister, RemovesOnlySelectedRankDeviceOwners) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a", 0));
    RegisterOrFail(table, Registration("instance-a", 1));
    RegisterOrFail(table, Registration("instance-b", 0));
    const ProjectedPrefix prefix = Prefix(31);
    const EngineOwner a0 = DeviceOwner("instance-a", 0, "stream-a0");
    const EngineOwner a0_second_stream =
        DeviceOwner("instance-a", 0, "stream-a0-second");
    const EngineOwner a1 = DeviceOwner("instance-a", 1, "stream-a1");
    const EngineOwner b0 = DeviceOwner("instance-b", 0, "stream-b0");
    const SharedObjectOwner shared = SharedOwner();

    ASSERT_EQ(table.StoreEngine(Device({prefix}, a0)), "");
    ASSERT_EQ(table.StoreEngine(Device({prefix}, a0_second_stream)), "");
    ASSERT_EQ(table.StoreEngine(Device({prefix}, a1)), "");
    ASSERT_EQ(table.StoreEngine(Device({prefix}, b0)), "");
    ASSERT_EQ(
        table.StoreShared(Shared({prefix}, StorageTier::kCpuShare, shared)),
        "");

    ASSERT_EQ(table.Unregister(TestContext(), "instance-a", 0), "");
    auto snapshot = PrefixCacheTableTestPeer::Snapshot(table);
    const auto& state = snapshot.contexts.at(TestContext());
    EXPECT_EQ(state.instance_ranks.at("instance-a"), (std::set<int64_t>{1}));
    EXPECT_EQ(state.instance_ranks.at("instance-b"), (std::set<int64_t>{0}));
    EXPECT_EQ(state.blocks.at(prefix).device_owners,
              (std::set<EngineOwner>{a1, b0}));
    EXPECT_EQ(state.blocks.at(prefix).cpu_share_owners,
              (std::set<SharedObjectOwner>{shared}));

    ASSERT_EQ(table.Unregister(TestContext(), "instance-a", 1), "");
    snapshot = PrefixCacheTableTestPeer::Snapshot(table);
    EXPECT_FALSE(snapshot.contexts.at(TestContext())
                     .instance_ranks.contains("instance-a"));
    EXPECT_EQ(
        snapshot.contexts.at(TestContext()).blocks.at(prefix).device_owners,
        (std::set<EngineOwner>{b0}));
    EXPECT_EQ(
        snapshot.contexts.at(TestContext()).blocks.at(prefix).cpu_share_owners,
        (std::set<SharedObjectOwner>{shared}));
}

TEST(Query, ExactTwoInstanceSharedCacheExample) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-1", 0));
    RegisterOrFail(table, Registration("instance-2", 1));
    const auto tokens = Tokens(48);
    const auto hashes = Hashes(tokens);
    ASSERT_EQ(hashes.size(), 3u);

    ASSERT_EQ(
        table.StoreEngine(Device({hashes[0], hashes[1]},
                                 DeviceOwner("instance-1", 0, "engine-1"))),
        "");
    ASSERT_EQ(table.StoreShared(Shared(hashes, StorageTier::kCpuShare,
                                       SharedOwner("cpu-object"))),
              "");
    ASSERT_EQ(table.StoreShared(Shared(hashes, StorageTier::kDisk,
                                       SharedOwner("disk-object"))),
              "");

    const auto results = table.Query(TestContext(), tokens);
    ASSERT_EQ(results.size(), 2u);

    const CacheHitResult& first = results.at("instance-1");
    EXPECT_EQ(first.longest_match_tokens, 48);
    EXPECT_EQ(first.device, 32);
    EXPECT_EQ(first.dp, (std::map<int64_t, int64_t>{{0, 32}}));
    EXPECT_EQ(first.rank_matches, (std::map<int64_t, RankCacheHitResult>{
                                      {0, RankMatch(32, 32, 48, 48)}}));
    EXPECT_EQ(first.cpu_share, 48);
    EXPECT_EQ(first.disk, 48);

    const CacheHitResult& second = results.at("instance-2");
    EXPECT_EQ(second.longest_match_tokens, 48);
    EXPECT_EQ(second.device, 0);
    EXPECT_EQ(second.dp, (std::map<int64_t, int64_t>{{1, 0}}));
    EXPECT_EQ(
        second.rank_matches,
        (std::map<int64_t, RankCacheHitResult>{{1, RankMatch(0, 0, 48, 48)}}));
    EXPECT_EQ(second.cpu_share, 48);
    EXPECT_EQ(second.disk, 48);
}

TEST(Query, TrailingPartialBlockNeverReportsMoreThanPromptTokens) {
    PrefixCacheTable table;
    auto registration = Registration();
    registration.profile = SglangProfile();
    registration.publisher_kind = PublisherKind::kSglang;
    RegisterOrFail(table, registration);

    // 40 tokens over a 16-token block size: two whole blocks plus a trailing
    // block that only covers 8 tokens.
    const auto tokens = Tokens(40);
    const auto hashes = SglangHashes(tokens);
    ASSERT_EQ(hashes.size(), 3u);

    ASSERT_EQ(table.StoreEngine(Device({hashes[0], hashes[1], hashes[2]})), "");
    ASSERT_EQ(table.StoreShared(Shared(hashes, StorageTier::kCpuShare)), "");
    ASSERT_EQ(table.StoreShared(Shared(hashes, StorageTier::kDisk)), "");

    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 40);
    EXPECT_EQ(result.device, 40);
    EXPECT_EQ(result.dp, (std::map<int64_t, int64_t>{{0, 40}}));
    EXPECT_EQ(result.rank_matches, (std::map<int64_t, RankCacheHitResult>{
                                       {0, RankMatch(40, 40, 40, 40)}}));
    EXPECT_EQ(result.cpu_share, 40);
    EXPECT_EQ(result.disk, 40);
}

TEST(Query, WholeBlockRunIsUnaffectedByThePromptLengthClamp) {
    PrefixCacheTable table;
    auto registration = Registration();
    registration.profile = SglangProfile();
    registration.publisher_kind = PublisherKind::kSglang;
    RegisterOrFail(table, registration);

    const auto tokens = Tokens(40);
    const auto hashes = SglangHashes(tokens);
    ASSERT_EQ(hashes.size(), 3u);

    // Only the two whole blocks are indexed; the partial tail misses.
    ASSERT_EQ(
        table.StoreShared(Shared({hashes[0], hashes[1]}, StorageTier::kDisk)),
        "");

    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 32);
    EXPECT_EQ(result.device, 0);
    EXPECT_EQ(result.cpu_share, 0);
    EXPECT_EQ(result.disk, 32);
}

TEST(Query, BigramFullMatchReportsOneFewerPositionThanPromptTokens) {
    PrefixCacheTable table;
    auto registration = Registration();
    registration.profile = SglangBigramProfile();
    registration.publisher_kind = PublisherKind::kSglang;
    RegisterOrFail(table, registration);

    // 40 raw tokens over a 16-token block size. The bigram chain covers 39
    // logical positions, so it is two whole blocks plus a trailing block of 7.
    const auto tokens = Tokens(40);
    const auto hashes = SglangBigramHashes(tokens);
    ASSERT_EQ(hashes.size(), 3u);

    ASSERT_EQ(table.StoreEngine(Device({hashes[0], hashes[1], hashes[2]})), "");
    ASSERT_EQ(table.StoreShared(Shared(hashes, StorageTier::kCpuShare)), "");
    ASSERT_EQ(table.StoreShared(Shared(hashes, StorageTier::kDisk)), "");

    // 39, not 40 and not the 48 a whole-block count would report.
    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 39);
    EXPECT_EQ(result.device, 39);
    EXPECT_EQ(result.dp, (std::map<int64_t, int64_t>{{0, 39}}));
    EXPECT_EQ(result.rank_matches, (std::map<int64_t, RankCacheHitResult>{
                                       {0, RankMatch(39, 39, 39, 39)}}));
    EXPECT_EQ(result.cpu_share, 39);
    EXPECT_EQ(result.disk, 39);
}

TEST(Query, BigramWholeBlockRunIsUnaffectedByTheLogicalLengthClamp) {
    PrefixCacheTable table;
    auto registration = Registration();
    registration.profile = SglangBigramProfile();
    registration.publisher_kind = PublisherKind::kSglang;
    RegisterOrFail(table, registration);

    const auto tokens = Tokens(40);
    const auto hashes = SglangBigramHashes(tokens);
    ASSERT_EQ(hashes.size(), 3u);

    // Only the two whole blocks are indexed; the partial tail misses. The
    // clamp must not pull this below the 32 positions those blocks hold.
    ASSERT_EQ(
        table.StoreShared(Shared({hashes[0], hashes[1]}, StorageTier::kDisk)),
        "");

    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 32);
    EXPECT_EQ(result.device, 0);
    EXPECT_EQ(result.cpu_share, 0);
    EXPECT_EQ(result.disk, 32);
}

TEST(Query, DeviceCpuAndDiskExtendOneCumulativePrefix) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const auto tokens = Tokens(64);
    const auto hashes = Hashes(tokens);
    ASSERT_EQ(hashes.size(), 4u);

    ASSERT_EQ(table.StoreEngine(Device({hashes[0], hashes[1]})), "");
    ASSERT_EQ(table.StoreShared(Shared({hashes[2]}, StorageTier::kCpuShare)),
              "");
    ASSERT_EQ(table.StoreShared(Shared({hashes[3]}, StorageTier::kDisk)), "");

    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 64);
    EXPECT_EQ(result.device, 32);
    EXPECT_EQ(result.dp, (std::map<int64_t, int64_t>{{0, 32}}));
    EXPECT_EQ(result.rank_matches, (std::map<int64_t, RankCacheHitResult>{
                                       {0, RankMatch(32, 32, 48, 64)}}));
    EXPECT_EQ(result.cpu_share, 48);
    EXPECT_EQ(result.disk, 64);
}

TEST(Query, EmptyCpuPhaseFallsThroughToDiskAtSameBlock) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const auto tokens = Tokens(48);
    const auto hashes = Hashes(tokens);
    ASSERT_EQ(hashes.size(), 3u);

    ASSERT_EQ(table.StoreEngine(Device({hashes[0]})), "");
    ASSERT_EQ(
        table.StoreShared(Shared({hashes[1], hashes[2]}, StorageTier::kDisk)),
        "");

    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 48);
    EXPECT_EQ(result.device, 16);
    EXPECT_EQ(result.dp, (std::map<int64_t, int64_t>{{0, 16}}));
    EXPECT_EQ(result.rank_matches, (std::map<int64_t, RankCacheHitResult>{
                                       {0, RankMatch(16, 16, 16, 48)}}));
    EXPECT_EQ(result.cpu_share, 16);
    EXPECT_EQ(result.disk, 48);
}

TEST(Query, CompleteDeviceCoverageCarriesThroughLowerTierBoundaries) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const auto tokens = Tokens(48);
    const auto hashes = Hashes(tokens);
    ASSERT_EQ(hashes.size(), 3u);

    ASSERT_EQ(table.StoreEngine(Device(hashes)), "");

    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 48);
    EXPECT_EQ(result.device, 48);
    EXPECT_EQ(result.dp, (std::map<int64_t, int64_t>{{0, 48}}));
    EXPECT_EQ(result.rank_matches, (std::map<int64_t, RankCacheHitResult>{
                                       {0, RankMatch(48, 48, 48, 48)}}));
    EXPECT_EQ(result.cpu_share, 48);
    EXPECT_EQ(result.disk, 48);
}

TEST(Query, DuplicateTierPresenceIsAttributedOnce) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const auto tokens = Tokens(48);
    const auto hashes = Hashes(tokens);
    ASSERT_EQ(hashes.size(), 3u);

    ASSERT_EQ(table.StoreEngine(Device({hashes[0]})), "");
    ASSERT_EQ(table.StoreShared(
                  Shared({hashes[0], hashes[1]}, StorageTier::kCpuShare)),
              "");
    ASSERT_EQ(table.StoreShared(Shared(hashes, StorageTier::kDisk)), "");

    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 48);
    EXPECT_EQ(result.device, 16);
    EXPECT_EQ(result.dp, (std::map<int64_t, int64_t>{{0, 16}}));
    EXPECT_EQ(result.rank_matches, (std::map<int64_t, RankCacheHitResult>{
                                       {0, RankMatch(16, 16, 32, 48)}}));
    EXPECT_EQ(result.cpu_share, 32);
    EXPECT_EQ(result.disk, 48);
}

TEST(Query, CumulativeTierIncludesHigherTierAfterLowerTierBlocks) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const auto tokens = Tokens(64);
    const auto hashes = Hashes(tokens);
    ASSERT_EQ(hashes.size(), 4u);

    ASSERT_EQ(table.StoreEngine(Device({hashes[0]})), "");
    ASSERT_EQ(table.StoreShared(Shared({hashes[2]}, StorageTier::kCpuShare)),
              "");
    ASSERT_EQ(
        table.StoreShared(Shared({hashes[1], hashes[3]}, StorageTier::kDisk)),
        "");

    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 64);
    EXPECT_EQ(result.device, 16);
    EXPECT_EQ(result.dp, (std::map<int64_t, int64_t>{{0, 16}}));
    EXPECT_EQ(result.rank_matches, (std::map<int64_t, RankCacheHitResult>{
                                       {0, RankMatch(16, 16, 16, 64)}}));
    EXPECT_EQ(result.cpu_share, 16);
    EXPECT_EQ(result.disk, 64);
}

TEST(Query, VllmSharedCpuSupersedesLocalAcrossRanksAndPrefix) {
    PrefixCacheTable table;
    for (const auto& registration :
         {Registration(), Registration("instance-a", 1),
          Registration("instance-b")}) {
        RegisterOrFail(table, registration);
    }
    const auto tokens = Tokens(80);
    const auto hashes = Hashes(tokens);
    auto host = Device({hashes[0], hashes[2]});
    host.tier = StorageTier::kCpuLocal;
    ASSERT_EQ(table.StoreEngine(host), "");
    ASSERT_EQ(table.StoreEngine(host), "");
    ASSERT_EQ(table.StoreEngine(Device({hashes[1]})), "");
    auto disk = Device({hashes[3]});
    disk.tier = StorageTier::kDisk;
    ASSERT_EQ(table.StoreEngine(disk), "");
    auto hits = table.Query(TestContext(), tokens);
    EXPECT_EQ(hits.at("instance-a").rank_matches.at(0),
              RankMatch(0, 48, 48, 64));
    EXPECT_EQ(hits.at("instance-a").rank_matches.at(1), RankMatch(0, 0, 0, 0));
    EXPECT_EQ(hits.at("instance-b").cpu_share, 0);
    auto shared = Shared(hashes, StorageTier::kCpuShare);
    ASSERT_EQ(table.StoreShared(shared), "");
    EXPECT_EQ(table.Query(TestContext(), tokens).at("instance-b").cpu_share,
              80);
    EXPECT_TRUE(Presence(table, hashes[0]).cpu_local_owners.empty());
    EXPECT_EQ(
        table.Query(TestContext(), tokens).at("instance-a").rank_matches.at(0),
        RankMatch(0, 0, 80, 80));
    ASSERT_EQ(table.RemoveShared(shared), "");
    EXPECT_EQ(table.Query(TestContext(), tokens).at("instance-a").cpu_share, 0);
    EXPECT_EQ(table.Query(TestContext(), tokens).at("instance-b").cpu_share, 0);
    ASSERT_EQ(table.Unregister(TestContext(), "instance-a", 0), "");
    RegisterOrFail(table, Registration());
    hits = table.Query(TestContext(), tokens);
    EXPECT_EQ(hits.at("instance-a").rank_matches.at(0), RankMatch(0, 0, 0, 0));
    EXPECT_EQ(table.GetGlobalView().contexts.at(0).prefix_count, 0u);
}

TEST(Query, FourTierInterleavedPrefixesAndGaps) {
    struct Case {
        // DEVICE, local CPU, shared CPU, local disk, shared disk, absent.
        std::string tiers;
        RankCacheHitResult expected;
    };
    for (const auto& example :
         std::vector<Case>{{"LNSD", RankMatch(0, 32, 48, 64)},
                           {"SLND", RankMatch(0, 0, 48, 64)},
                           {"NSL-", RankMatch(16, 16, 48, 48)},
                           {"S-SN", RankMatch(0, 0, 16, 16)},
                           {"SSSS", RankMatch(0, 0, 64, 64)},
                           {"LLLL", RankMatch(0, 64, 64, 64)},
                           {"SLDS", RankMatch(0, 0, 32, 64)}}) {
        SCOPED_TRACE(example.tiers);
        PrefixCacheTable table;
        RegisterOrFail(table, Registration());
        const auto tokens = Tokens(64);
        const auto hashes = Hashes(tokens);
        for (size_t i = 0; i < hashes.size(); ++i) {
            const char tier = example.tiers[i];
            if (tier == '-') continue;
            if (tier == 'S') {
                ASSERT_EQ(table.StoreShared(
                              Shared({hashes[i]}, StorageTier::kCpuShare)),
                          "");
            } else {
                auto mutation = Device({hashes[i]});
                mutation.tier = tier == 'N'   ? StorageTier::kDevice
                                : tier == 'L' ? StorageTier::kCpuLocal
                                              : StorageTier::kDisk;
                ASSERT_EQ(table.StoreEngine(mutation), "");
            }
        }
        const auto result = table.Query(TestContext(), tokens).at("instance-a");
        EXPECT_EQ(result.rank_matches.at(0), example.expected);
        EXPECT_EQ(result.dp.at(0), example.expected.device);
        EXPECT_EQ(result.device, example.expected.device);
        EXPECT_EQ(result.cpu_local, example.expected.cpu_local);
        EXPECT_EQ(result.cpu_share, example.expected.cpu_share);
        EXPECT_EQ(result.longest_match_tokens, example.expected.disk);
        // NSL- extends by 32 at the shared boundary, but only 16 tokens live
        // in Store: cumulative boundaries are not per-tier transfer volumes.
    }
}

TEST(Query, FourTierOwnersRemainIndependentAcrossRanksAndLifecycle) {
    PrefixCacheTable table;
    for (const auto& [instance, rank] :
         std::vector<std::pair<std::string, int64_t>>{
             {"instance-a", 0}, {"instance-a", 1}, {"instance-b", 0}}) {
        auto registration =
            Registration(instance, rank, PublisherKind::kSglang);
        registration.profile = SglangProfile();
        RegisterOrFail(table, registration);
    }
    const auto tokens = Tokens(48);
    const auto hashes = SglangHashes(tokens);
    auto local = Device(hashes);
    local.tier = StorageTier::kCpuLocal;
    const auto shared = Shared(hashes, StorageTier::kCpuShare);
    ASSERT_EQ(table.StoreEngine(local), "");
    ASSERT_EQ(table.StoreEngine(local), "");
    ASSERT_EQ(table.StoreShared(shared), "");
    const auto presence = Presence(table, hashes[0]);
    EXPECT_EQ(presence.cpu_local_owners, (std::set<EngineOwner>{local.owner}));
    EXPECT_EQ(presence.cpu_share_owners,
              (std::set<SharedObjectOwner>{shared.owner}));
    auto hits = table.Query(TestContext(), tokens);
    EXPECT_EQ(hits.at("instance-a").rank_matches.at(0),
              RankMatch(0, 48, 48, 48));
    EXPECT_EQ(hits.at("instance-a").rank_matches.at(1),
              RankMatch(0, 0, 48, 48));
    EXPECT_EQ(hits.at("instance-b").rank_matches.at(0),
              RankMatch(0, 0, 48, 48));
    ASSERT_EQ(table.ClearShared(ClearFor(shared.owner)), "");
    hits = table.Query(TestContext(), tokens);
    EXPECT_EQ(hits.at("instance-a").rank_matches.at(0),
              RankMatch(0, 48, 48, 48));
    EXPECT_EQ(hits.at("instance-a").rank_matches.at(1), RankMatch(0, 0, 0, 0));
    EXPECT_EQ(hits.at("instance-b").disk, 0);
    ASSERT_EQ(table.StoreShared(shared), "");
    ASSERT_EQ(table.RemoveEngine(local), "");
    hits = table.Query(TestContext(), tokens);
    EXPECT_EQ(hits.at("instance-a").rank_matches.at(0),
              RankMatch(0, 0, 48, 48));
    ASSERT_EQ(table.StoreEngine(local), "");
    ASSERT_EQ(table.Unregister(TestContext(), "instance-a", 0), "");
    auto replacement = Registration("instance-a", 0, PublisherKind::kSglang);
    replacement.profile = SglangProfile();
    RegisterOrFail(table, replacement);
    EXPECT_EQ(
        table.Query(TestContext(), tokens).at("instance-a").rank_matches.at(0),
        RankMatch(0, 0, 48, 48));
}

TEST(Mutations, VllmCpuLocalYieldsToSharedAcrossInstancesAndRanks) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a", 0));
    RegisterOrFail(table, Registration("instance-a", 1));
    RegisterOrFail(table, Registration("instance-b", 0));
    const auto tokens = Tokens(32);
    const auto hashes = Hashes(tokens);
    ASSERT_EQ(hashes.size(), 2u);
    const auto a0 = DeviceOwner("instance-a", 0, "stream-a0");
    const auto a1 = DeviceOwner("instance-a", 1, "stream-a1");
    const auto b0 = DeviceOwner("instance-b", 0, "stream-b0");
    auto local_a0 = Device({hashes[0]}, a0);
    local_a0.tier = StorageTier::kCpuLocal;
    auto local_a1 = Device({hashes[0]}, a1);
    local_a1.tier = StorageTier::kCpuLocal;
    auto local_b0 = Device({hashes[0]}, b0);
    local_b0.tier = StorageTier::kCpuLocal;
    ASSERT_EQ(table.StoreEngine(local_a0), "");
    ASSERT_EQ(table.StoreEngine(local_a1), "");
    ASSERT_EQ(table.StoreEngine(local_b0), "");
    ASSERT_EQ(table.StoreEngine(Device({hashes[0]}, a0)), "");
    ASSERT_EQ(table.StoreShared(Shared({hashes[0]}, StorageTier::kDisk)), "");
    EXPECT_EQ(Presence(table, hashes[0]).cpu_local_owners.size(), 3u);

    const auto shared_a = Shared({hashes[0]}, StorageTier::kCpuShare);
    const auto shared_b =
        Shared({hashes[0]}, StorageTier::kCpuShare, SharedOwner("object-b"));
    ASSERT_EQ(table.StoreShared(shared_a), "");
    EXPECT_TRUE(Presence(table, hashes[0]).cpu_local_owners.empty());
    EXPECT_EQ(Presence(table, hashes[0]).device_owners,
              (std::set<EngineOwner>{a0}));
    EXPECT_EQ(Presence(table, hashes[0]).disk_owners.size(), 1u);

    const auto before = PrefixCacheTableTestPeer::Snapshot(table);
    const auto order = PrefixCacheTableTestPeer::Order(table, TestContext());
    ASSERT_EQ(table.StoreEngine(local_a0), "");
    ASSERT_EQ(table.StoreEngine(local_b0), "");
    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), before);
    EXPECT_EQ(PrefixCacheTableTestPeer::Order(table, TestContext()).write_order,
              order.write_order);
    ASSERT_EQ(table.StoreShared(shared_b), "");
    ASSERT_EQ(table.RemoveShared(shared_a), "");
    EXPECT_TRUE(Presence(table, hashes[0]).cpu_local_owners.empty());
    ASSERT_EQ(table.RemoveShared(shared_b), "");
    EXPECT_TRUE(Presence(table, hashes[0]).cpu_local_owners.empty());
    ASSERT_EQ(table.StoreEngine(local_b0), "");
    EXPECT_EQ(Presence(table, hashes[0]).cpu_local_owners,
              (std::set<EngineOwner>{b0}));
    ASSERT_EQ(table.RemoveEngine(local_b0), "");
    EXPECT_TRUE(Presence(table, hashes[0]).cpu_local_owners.empty());

    const auto shared_first = Shared({hashes[1]}, StorageTier::kCpuShare);
    auto later_local = Device({hashes[1]}, a0);
    later_local.tier = StorageTier::kCpuLocal;
    ASSERT_EQ(table.StoreShared(shared_first), "");
    ASSERT_EQ(table.StoreEngine(later_local), "");
    EXPECT_TRUE(Presence(table, hashes[1]).cpu_local_owners.empty());
    ASSERT_EQ(table.RemoveShared(shared_first), "");
    EXPECT_FALSE(
        PrefixCacheTableTestPeer::Presence(table, TestContext(), hashes[1])
            .has_value());
    ASSERT_EQ(table.StoreEngine(later_local), "");
    EXPECT_EQ(Presence(table, hashes[1]).cpu_local_owners,
              (std::set<EngineOwner>{a0}));
}

TEST(Mutations, ConcurrentVllmLocalAndSharedStoresKeepSharedOnly) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    for (uint64_t value = 100; value < 132; ++value) {
        const auto prefix = Prefix(value);
        auto local = Device({prefix});
        local.tier = StorageTier::kCpuLocal;
        const auto shared = Shared({prefix}, StorageTier::kCpuShare);
        std::barrier start(3);
        std::string local_error;
        std::string shared_error;
        std::thread local_writer([&] {
            start.arrive_and_wait();
            local_error = table.StoreEngine(local);
        });
        std::thread shared_writer([&] {
            start.arrive_and_wait();
            shared_error = table.StoreShared(shared);
        });
        start.arrive_and_wait();
        local_writer.join();
        shared_writer.join();
        ASSERT_TRUE(local_error.empty()) << local_error;
        ASSERT_TRUE(shared_error.empty()) << shared_error;
        const auto presence = Presence(table, prefix);
        EXPECT_TRUE(presence.cpu_local_owners.empty());
        EXPECT_EQ(presence.cpu_share_owners,
                  (std::set<SharedObjectOwner>{shared.owner}));
    }
}

// In chunk mode, vLLM's OffloadingConnector announces an offloaded chunk with
// all of its block hashes. Chunks that overlap a shared prefix which is not
// chunk-aligned re-announce the shared hashes, and evicting a chunk removes
// all of its hashes, so consumers must reference-count the announcements
// (vllm/distributed/kv_transfer/kv_connector/v1/offloading/events.py).
// One chunk is 4 blocks of 16 tokens here.
TEST(Mutations, VllmCpuLocalOverlappingChunksSurviveOneChunkEviction) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());

    // Request A has 8 blocks. Request B shares A's first 6 blocks and then
    // diverges, so B's second chunk is a different chunk that re-announces
    // A's blocks 4 and 5.
    const std::vector<int32_t> tokens_a = Tokens(128);
    std::vector<int32_t> tokens_b = tokens_a;
    for (size_t i = 96; i < tokens_b.size(); ++i) {
        tokens_b[i] = 100000 + static_cast<int32_t>(i);
    }
    const auto ha = Hashes(tokens_a);
    const auto hb = Hashes(tokens_b);
    ASSERT_EQ(ha.size(), 8u);
    ASSERT_EQ(hb.size(), 8u);
    ASSERT_EQ(ha[5], hb[5]);
    ASSERT_NE(ha[6], hb[6]);

    auto chunk = [](const std::vector<ProjectedPrefix>& hashes, size_t first) {
        auto mutation = Device(std::vector<ProjectedPrefix>(
            hashes.begin() + first, hashes.begin() + first + 4));
        mutation.tier = StorageTier::kCpuLocal;
        return mutation;
    };
    const auto a_chunk0 = chunk(ha, 0);
    const auto a_chunk1 = chunk(ha, 4);
    const auto b_chunk1 = chunk(hb, 4);  // re-announces ha[4] and ha[5]
    auto b_hit = [&] {
        return table.Query(TestContext(), tokens_b)
            .at("instance-a")
            .rank_matches.at(0);
    };
    auto local_owners = [&](ProjectedPrefix prefix) {
        const auto presence =
            PrefixCacheTableTestPeer::Presence(table, TestContext(), prefix);
        return presence ? presence->cpu_local_owners : std::set<EngineOwner>{};
    };
    ASSERT_EQ(table.StoreEngine(a_chunk0), "");
    ASSERT_EQ(table.StoreEngine(a_chunk1), "");
    ASSERT_EQ(table.StoreEngine(b_chunk1), "");
    EXPECT_EQ(b_hit(), RankMatch(0, 128, 128, 128));

    // vLLM evicts A's second chunk: BlockRemoved for ha[4..7]. Both of B's
    // chunks are still in vLLM's CPU tier, so all of B's prompt can still be
    // loaded from it.
    ASSERT_EQ(table.RemoveEngine(a_chunk1), "");
    EXPECT_EQ(b_hit(), RankMatch(0, 128, 128, 128));
    EXPECT_EQ(local_owners(ha[4]), (std::set<EngineOwner>{a_chunk1.owner}));
    EXPECT_EQ(local_owners(ha[5]), (std::set<EngineOwner>{a_chunk1.owner}));
    EXPECT_TRUE(local_owners(ha[6]).empty());
    EXPECT_TRUE(local_owners(ha[7]).empty());
    // A's prompt is not checked here: vLLM looks up one key per chunk (the
    // chunk's last block hash), so it can load only A's first chunk (64
    // tokens), while this block-level index also sees ha[4] and ha[5]
    // through B's chunk.

    // Evicting B's second chunk removes the last announcement of ha[4] and
    // ha[5]; only A's first chunk is left.
    ASSERT_EQ(table.RemoveEngine(b_chunk1), "");
    EXPECT_TRUE(local_owners(ha[4]).empty());
    EXPECT_TRUE(local_owners(ha[5]).empty());
    EXPECT_EQ(b_hit(), RankMatch(0, 64, 64, 64));
}

// A vLLM owner's announcement count must not outlive its ownership: after a
// clear, an unregister, or a Mooncake shared CPU store drops the owner, one
// new store and one removal leave no local owner.
TEST(Mutations, VllmCpuLocalCountsResetWhenOwnershipIsDropped) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const auto hashes = Hashes(Tokens(16));
    ASSERT_EQ(hashes.size(), 1u);
    auto local = Device(hashes);
    local.tier = StorageTier::kCpuLocal;
    // A disk copy keeps the block in the index through every step below.
    ASSERT_EQ(table.StoreShared(Shared(hashes, StorageTier::kDisk)), "");
    auto announce_twice = [&] {
        ASSERT_EQ(table.StoreEngine(local), "");
        ASSERT_EQ(table.StoreEngine(local), "");
    };
    auto store_and_remove_leave_no_owner = [&](const char* after) {
        SCOPED_TRACE(after);
        ASSERT_EQ(table.StoreEngine(local), "");
        ASSERT_EQ(table.RemoveEngine(local), "");
        EXPECT_TRUE(Presence(table, hashes[0]).cpu_local_owners.empty());
    };

    // A clear of every local tier, as vLLM's AllBlocksCleared is applied.
    auto clear = ClearFor(local.owner);
    clear.tier = std::nullopt;
    announce_twice();
    ASSERT_EQ(table.ClearEngine(clear), "");
    store_and_remove_leave_no_owner("ClearEngine");

    announce_twice();
    ASSERT_EQ(table.Unregister(TestContext(), "instance-a", 0), "");
    RegisterOrFail(table, Registration());
    store_and_remove_leave_no_owner("Unregister");

    const auto shared = Shared(hashes, StorageTier::kCpuShare);
    announce_twice();
    ASSERT_EQ(table.StoreShared(shared), "");
    ASSERT_EQ(table.RemoveShared(shared), "");
    store_and_remove_leave_no_owner("StoreShared");
}

TEST(Mutations, FourTierMutationsRejectWrongOwnerFamily) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    auto engine = Device({Prefix(1)});
    engine.tier = StorageTier::kCpuShare;
    EXPECT_FALSE(table.StoreEngine(engine).empty());
    EXPECT_FALSE(table.RemoveEngine(engine).empty());
    auto clear = ClearFor();
    clear.tier = StorageTier::kCpuShare;
    EXPECT_FALSE(table.ClearEngine(clear).empty());
    for (auto tier : {StorageTier::kDevice, StorageTier::kCpuLocal}) {
        auto shared = Shared({Prefix(1)}, tier);
        EXPECT_FALSE(table.StoreShared(shared).empty());
        EXPECT_FALSE(table.RemoveShared(shared).empty());
        EXPECT_FALSE(table.ClearShared(ClearFor(shared.owner, tier)).empty());
    }
    EXPECT_EQ(table.GetGlobalView().contexts.at(0).prefix_count, 0u);
}

TEST(Query, FourTierLocalPartialTailUsesProfileLogicalPositions) {
    const auto tokens = Tokens(40);
    for (bool bigram : {false, true}) {
        SCOPED_TRACE(bigram);
        PrefixCacheTable table;
        auto registration = Registration();
        registration.profile = bigram ? SglangBigramProfile() : SglangProfile();
        registration.publisher_kind = PublisherKind::kSglang;
        RegisterOrFail(table, registration);
        const auto hashes =
            bigram ? SglangBigramHashes(tokens) : SglangHashes(tokens);
        ASSERT_EQ(hashes.size(), 3u);
        auto local = Device(hashes);
        local.tier = StorageTier::kCpuLocal;
        ASSERT_EQ(table.StoreEngine(local), "");
        const int64_t positions = bigram ? 39 : 40;
        EXPECT_EQ(table.Query(TestContext(), tokens)
                      .at("instance-a")
                      .rank_matches.at(0),
                  RankMatch(0, positions, positions, positions));
        local.prefixes = {hashes[2]};
        ASSERT_EQ(table.RemoveEngine(local), "");
        ASSERT_EQ(
            table.StoreShared(Shared({hashes[2]}, StorageTier::kCpuShare)), "");
        EXPECT_EQ(table.Query(TestContext(), tokens)
                      .at("instance-a")
                      .rank_matches.at(0),
                  RankMatch(0, 32, positions, positions));
    }
}

TEST(Query, DiskKeepsLocalRankAndSharedOwnershipInFourTierResults) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    RegisterOrFail(table, Registration("instance-a", 1));
    const auto tokens = Tokens(48);
    const auto hashes = Hashes(tokens);
    ASSERT_EQ(table.StoreShared(Shared({hashes[0]}, StorageTier::kCpuShare)),
              "");
    auto local_disk = Device({hashes[1]}, DeviceOwner("instance-a", 1));
    local_disk.tier = StorageTier::kDisk;
    ASSERT_EQ(table.StoreEngine(local_disk), "");
    ASSERT_EQ(table.StoreShared(Shared({hashes[2]}, StorageTier::kDisk)), "");
    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.rank_matches.at(0), RankMatch(0, 0, 16, 16));
    EXPECT_EQ(result.rank_matches.at(1), RankMatch(0, 0, 16, 48));
    EXPECT_EQ(result.cpu_share, 16);
    EXPECT_EQ(result.disk, 48);
    EXPECT_EQ(result.longest_match_tokens, 48);
}

TEST(Mutations, ClearLocalTiersKeepsOtherSourcesAndSharedStore) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    RegisterOrFail(table, Registration("instance-b"));
    const auto tokens = Tokens(16);
    const auto hashes = Hashes(tokens);
    auto local = Device(hashes);
    local.tier = StorageTier::kCpuLocal;
    ASSERT_EQ(table.StoreEngine(local), "");
    auto other = Device(hashes, DeviceOwner("instance-b"));
    other.tier = StorageTier::kDisk;
    ASSERT_EQ(table.StoreEngine(other), "");
    const auto shared = Shared(hashes, StorageTier::kCpuShare);
    ASSERT_EQ(table.StoreShared(shared), "");
    auto clear = ClearFor();
    clear.tier = std::nullopt;
    ASSERT_EQ(table.ClearEngine(clear), "");
    EXPECT_EQ(table.Query(TestContext(), tokens).at("instance-a").cpu_share,
              16);
    ASSERT_EQ(table.RemoveShared(shared), "");
    const auto hits = table.Query(TestContext(), tokens);
    EXPECT_EQ(hits.at("instance-a").disk, 0);
    EXPECT_EQ(hits.at("instance-b").rank_matches.at(0), RankMatch(0, 0, 0, 16));
    local.owner.dp_rank = 2;
    EXPECT_NE(table.StoreEngine(local), "");
    local.owner.dp_rank = 0;
    local.tier = static_cast<StorageTier>(99);
    EXPECT_NE(table.StoreEngine(local), "");
}

TEST(Query, DiskMissIgnoresAllLaterIsolatedBlocks) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const auto tokens = Tokens(80);
    const auto hashes = Hashes(tokens);
    ASSERT_EQ(hashes.size(), 5u);

    ASSERT_EQ(table.StoreEngine(Device({hashes[0], hashes[4]})), "");
    ASSERT_EQ(table.StoreShared(
                  Shared({hashes[1], hashes[4]}, StorageTier::kCpuShare)),
              "");
    ASSERT_EQ(
        table.StoreShared(Shared({hashes[3], hashes[4]}, StorageTier::kDisk)),
        "");

    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 32);
    EXPECT_EQ(result.device, 16);
    EXPECT_EQ(result.dp, (std::map<int64_t, int64_t>{{0, 16}}));
    EXPECT_EQ(result.rank_matches, (std::map<int64_t, RankCacheHitResult>{
                                       {0, RankMatch(16, 16, 32, 32)}}));
    EXPECT_EQ(result.cpu_share, 32);
    EXPECT_EQ(result.disk, 32);
}

TEST(Query, DifferentRanksNeverFabricateOneDevicePrefix) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a", 0));
    RegisterOrFail(table, Registration("instance-a", 1));
    const auto tokens = Tokens(32);
    const auto hashes = Hashes(tokens);
    ASSERT_EQ(hashes.size(), 2u);

    ASSERT_EQ(table.StoreEngine(
                  Device({hashes[0]}, DeviceOwner("instance-a", 0, "rank-0"))),
              "");
    ASSERT_EQ(table.StoreEngine(
                  Device({hashes[1]}, DeviceOwner("instance-a", 1, "rank-1"))),
              "");

    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 16);
    EXPECT_EQ(result.device, 16);
    EXPECT_EQ(result.dp, (std::map<int64_t, int64_t>{{0, 16}, {1, 0}}));
    EXPECT_EQ(result.rank_matches,
              (std::map<int64_t, RankCacheHitResult>{
                  {0, RankMatch(16, 16, 16, 16)}, {1, RankMatch(0, 0, 0, 0)}}));
    EXPECT_EQ(result.dp.size(), result.rank_matches.size());
    EXPECT_EQ(result.cpu_share, 16);
    EXPECT_EQ(result.disk, 16);
}

TEST(Query, InstanceSummaryIsRealizedByMaximumDeviceRank) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a", 0));
    RegisterOrFail(table, Registration("instance-a", 1));
    const auto tokens = Tokens(64);
    const auto hashes = Hashes(tokens);
    ASSERT_EQ(hashes.size(), 4u);

    ASSERT_EQ(table.StoreEngine(Device({hashes[0], hashes[1]},
                                       DeviceOwner("instance-a", 0, "rank-0"))),
              "");
    ASSERT_EQ(table.StoreEngine(
                  Device({hashes[0]}, DeviceOwner("instance-a", 1, "rank-1"))),
              "");
    ASSERT_EQ(table.StoreShared(Shared({hashes[2]}, StorageTier::kCpuShare)),
              "");
    ASSERT_EQ(table.StoreShared(Shared({hashes[3]}, StorageTier::kDisk)), "");

    const auto result = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(result.dp, (std::map<int64_t, int64_t>{{0, 32}, {1, 16}}));
    EXPECT_EQ(result.rank_matches, (std::map<int64_t, RankCacheHitResult>{
                                       {0, RankMatch(32, 32, 48, 64)},
                                       {1, RankMatch(16, 16, 16, 16)}}));
    EXPECT_EQ(result.dp.size(), result.rank_matches.size());
    for (const auto& [rank, device] : result.dp) {
        ASSERT_TRUE(result.rank_matches.contains(rank));
        EXPECT_EQ(device, result.rank_matches.at(rank).device);
    }
    EXPECT_EQ(result.device, result.rank_matches.at(0).device);
    EXPECT_EQ(result.cpu_share, result.rank_matches.at(0).cpu_share);
    EXPECT_EQ(result.disk, result.rank_matches.at(0).disk);
    EXPECT_EQ(result.longest_match_tokens, result.rank_matches.at(0).disk);
}

TEST(Query, RegisteredZeroHitRanksAndIncompleteTailAreRetained) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a", 0));
    RegisterOrFail(table, Registration("instance-a", 2));
    const auto incomplete_tokens = Tokens(31);

    const auto results = table.Query(TestContext(), incomplete_tokens);
    ASSERT_EQ(results.size(), 1u);
    const auto& result = results.at("instance-a");
    EXPECT_EQ(result.longest_match_tokens, 0);
    EXPECT_EQ(result.dp, (std::map<int64_t, int64_t>{{0, 0}, {2, 0}}));
    EXPECT_EQ(result.rank_matches,
              (std::map<int64_t, RankCacheHitResult>{
                  {0, RankMatch(0, 0, 0, 0)}, {2, RankMatch(0, 0, 0, 0)}}));
    EXPECT_EQ(result.device, 0);
    EXPECT_EQ(result.cpu_share, 0);
    EXPECT_EQ(result.disk, 0);
}

TEST(Query, InstanceFilterAndUnknownContextAreLookupOnly) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a", 0));
    RegisterOrFail(table, Registration("instance-b", 1));
    const auto before = PrefixCacheTableTestPeer::Snapshot(table);

    const auto filtered =
        table.Query(TestContext(), Tokens(16), std::nullopt, "instance-b");
    ASSERT_EQ(filtered.size(), 1u);
    EXPECT_TRUE(filtered.contains("instance-b"));

    EXPECT_TRUE(
        table.Query(TestContext(), Tokens(16), std::nullopt, "unknown-instance")
            .empty());
    ContextKey unknown = TestContext();
    unknown.model_name = "missing";
    EXPECT_TRUE(table.Query(unknown, Tokens(16)).empty());
    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table), before);
}

TEST(Query, CacheSaltChangesHashesWithoutChangingContextIdentity) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const auto tokens = Tokens(16);
    const auto unsalted = Hashes(tokens);
    ASSERT_EQ(table.StoreEngine(Device(unsalted)), "");

    const auto hit = table.Query(TestContext(), tokens).at("instance-a");
    EXPECT_EQ(hit.longest_match_tokens, 16);

    const auto salted =
        table.Query(TestContext(), tokens, std::string("request-salt"))
            .at("instance-a");
    EXPECT_EQ(salted.longest_match_tokens, 0);
    EXPECT_EQ(table.GetGlobalView().context_count, 1);
}

TEST(GlobalView, ReportsProfileRegistrationAndOwnerMapSize) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a", 0));
    RegisterOrFail(table, Registration("instance-b", 1));
    ASSERT_EQ(table.StoreEngine(Device({Prefix(1), Prefix(2)})), "");

    const auto view = table.GetGlobalView();
    ASSERT_EQ(view.context_count, 1);
    ASSERT_EQ(view.contexts.size(), 1u);
    EXPECT_EQ(view.contexts[0].context, TestContext());
    EXPECT_EQ(view.contexts[0].profile, TestProfile());
    EXPECT_EQ(view.contexts[0].instance_ranks.at("instance-a"),
              (std::set<int64_t>{0}));
    EXPECT_EQ(view.contexts[0].instance_ranks.at("instance-b"),
              (std::set<int64_t>{1}));
    EXPECT_EQ(view.contexts[0].prefix_count, 2u);
}

TEST(Capacity, EvictsOldestWrittenPrefixesWhenOverLimit) {
    PrefixCacheTable table(10);
    RegisterOrFail(table, Registration());

    for (uint64_t i = 1; i <= 14; ++i) {
        ASSERT_EQ(table.StoreEngine(Device({Prefix(i)})), "");
    }

    const auto snapshot = PrefixCacheTableTestPeer::Snapshot(table);
    const auto& blocks = snapshot.contexts.at(TestContext()).blocks;
    EXPECT_LE(blocks.size(), 10u);
    EXPECT_TRUE(blocks.contains(Prefix(14)));
    EXPECT_FALSE(blocks.contains(Prefix(1)));
}

TEST(Capacity, UnlimitedWhenBlockLimitIsZero) {
    PrefixCacheTable table(0);
    RegisterOrFail(table, Registration());
    for (uint64_t i = 1; i <= 50; ++i) {
        ASSERT_EQ(table.StoreEngine(Device({Prefix(i)})), "");
    }
    EXPECT_EQ(PrefixCacheTableTestPeer::Snapshot(table)
                  .contexts.at(TestContext())
                  .blocks.size(),
              50u);
}

TEST(Capacity, OrderTrackingStaysInSyncWithBlocks) {
    PrefixCacheTable table(10);
    RegisterOrFail(table, Registration());
    const ContextKey context = TestContext();

    for (uint64_t i = 1; i <= 6; ++i) {
        ASSERT_EQ(table.StoreEngine(Device({Prefix(i)})), "");
    }
    auto sizes = PrefixCacheTableTestPeer::Order(table, context);
    EXPECT_EQ(sizes.blocks, 6u);
    EXPECT_EQ(sizes.write_order, 6u);
    EXPECT_EQ(sizes.order_pos, 6u);

    for (uint64_t i = 1; i <= 3; ++i) {
        ASSERT_EQ(table.RemoveEngine(Device({Prefix(i)})), "");
    }
    sizes = PrefixCacheTableTestPeer::Order(table, context);
    EXPECT_EQ(sizes.blocks, 3u);
    EXPECT_EQ(sizes.write_order, 3u);
    EXPECT_EQ(sizes.order_pos, 3u);

    ASSERT_EQ(table.ClearEngine(ClearFor()), "");
    sizes = PrefixCacheTableTestPeer::Order(table, context);
    EXPECT_EQ(sizes.blocks, 0u);
    EXPECT_EQ(sizes.write_order, 0u);
    EXPECT_EQ(sizes.order_pos, 0u);

    for (uint64_t i = 20; i <= 40; ++i) {
        ASSERT_EQ(table.StoreEngine(Device({Prefix(i)})), "");
    }
    sizes = PrefixCacheTableTestPeer::Order(table, context);
    EXPECT_LE(sizes.blocks, 10u);
    EXPECT_EQ(sizes.write_order, sizes.blocks);
    EXPECT_EQ(sizes.order_pos, sizes.blocks);
    EXPECT_GT(sizes.evicted_by_capacity, 0);
}

TEST(Query, MultiWordBitsetSlotRecyclingAndMultiStreamMatchOracle) {
    // Exercise >64 engine slots (spanning multiple 64-bit bitset words),
    // multi-stream refcounting, vLLM cpu_local eviction on cpu_share,
    // shared/engine disk coexistence, and Unregister + re-Register slot reuse.
    std::mt19937 rng(20261211);
    const ContextKey context = TestContext();
    const auto tokens = Tokens(256);  // 16 blocks of 16 tokens
    const auto prefixes = Hashes(tokens);
    ASSERT_EQ(prefixes.size(), 16u);

    PrefixCacheTable table(0);
    constexpr int kInstances = 24;
    constexpr int kRanks = 4;  // 96 slots -> spans word 0 and word 1
    for (int inst = 0; inst < kInstances; ++inst) {
        const std::string id = "inst-" + std::to_string(inst);
        for (int rank = 0; rank < kRanks; ++rank) {
            RegisterOrFail(table, Registration(id, rank));
        }
    }

    auto verify_against_oracle = [&](const char* stage) {
        SCOPED_TRACE(stage);
        EXPECT_EQ(table.Query(context, tokens),
                  ReferenceQuery(table, context, tokens));
        for (const char* filter :
             {"inst-0", "inst-15", "inst-16", "inst-23", "absent"}) {
            EXPECT_EQ(
                table.Query(context, tokens, std::nullopt, std::string(filter)),
                ReferenceQuery(table, context, tokens, std::string(filter)));
        }
    };

    // Populate multi-stream owners across device, cpu_local, and disk.
    for (int inst = 0; inst < kInstances; ++inst) {
        const std::string id = "inst-" + std::to_string(inst);
        for (int rank = 0; rank < kRanks; ++rank) {
            for (int stream = 0; stream < 3; ++stream) {
                const std::string s = "s-" + std::to_string(stream);
                for (size_t b = 0; b < prefixes.size(); ++b) {
                    for (auto tier :
                         {StorageTier::kDevice, StorageTier::kCpuLocal,
                          StorageTier::kDisk}) {
                        if (rng() % 3 == 0) continue;
                        auto mut =
                            Device({prefixes[b]}, DeviceOwner(id, rank, s));
                        mut.tier = tier;
                        ASSERT_EQ(table.StoreEngine(mut), "");
                    }
                }
            }
        }
    }
    verify_against_oracle("after initial multi-stream populate");

    // Add shared cpu_share (evicts vLLM cpu_local) and shared disk on subsets.
    for (size_t b = 0; b < prefixes.size(); ++b) {
        if (b % 3 == 0) {
            ASSERT_EQ(table.StoreShared(
                          Shared({prefixes[b]}, StorageTier::kCpuShare)),
                      "");
        }
        if (b % 4 == 0) {
            ASSERT_EQ(
                table.StoreShared(Shared({prefixes[b]}, StorageTier::kDisk,
                                         SharedOwner("d-obj-a", "d-s", "be"))),
                "");
            ASSERT_EQ(
                table.StoreShared(Shared({prefixes[b]}, StorageTier::kDisk,
                                         SharedOwner("d-obj-b", "d-s", "be"))),
                "");
        }
    }
    verify_against_oracle("after shared stores");

    // Remove one stream and clear another stream while leaving stream-2 alive.
    for (int inst = 0; inst < kInstances; inst += 2) {
        const std::string id = "inst-" + std::to_string(inst);
        for (int rank = 0; rank < kRanks; ++rank) {
            auto rem = Device(prefixes, DeviceOwner(id, rank, "s-0"));
            ASSERT_EQ(table.RemoveEngine(rem), "");
            rem.tier = StorageTier::kCpuLocal;
            ASSERT_EQ(table.RemoveEngine(rem), "");
            auto clr = ClearFor(DeviceOwner(id, rank, "s-1"));
            clr.tier = std::nullopt;
            ASSERT_EQ(table.ClearEngine(clr), "");
        }
    }
    verify_against_oracle("after stream removes and clears");

    // Remove one of the two shared disk objects, then clear the second.
    ASSERT_EQ(table.RemoveShared(Shared(prefixes, StorageTier::kDisk,
                                        SharedOwner("d-obj-a", "d-s", "be"))),
              "");
    verify_against_oracle("after partial shared disk remove");
    ASSERT_EQ(table.ClearShared(ClearFor(SharedOwner("d-obj-b", "d-s", "be"),
                                         StorageTier::kDisk)),
              "");
    verify_against_oracle("after shared disk clear");

    // Unregister endpoints from both word 0 and word 1, then register new
    // endpoints that recycle those exact slot IDs — must see zero stale bits.
    for (int inst : {0, 1, 15, 16, 17, 23}) {
        const std::string id = "inst-" + std::to_string(inst);
        for (int rank = 0; rank < kRanks; ++rank) {
            ASSERT_EQ(table.Unregister(context, id, rank), "");
        }
    }
    verify_against_oracle("after unregistering word0 and word1 instances");

    for (int inst = 0; inst < 6; ++inst) {
        const std::string id = "reused-" + std::to_string(inst);
        for (int rank = 0; rank < kRanks; ++rank) {
            RegisterOrFail(table, Registration(id, rank));
        }
    }
    verify_against_oracle("after slot recycling without new stores");

    // Store a partial prefix on recycled slots and verify exact match.
    std::vector<ProjectedPrefix> short_prefix(prefixes.begin(),
                                              prefixes.begin() + 5);
    ASSERT_EQ(
        table.StoreEngine(Device(short_prefix, DeviceOwner("reused-0", 0))),
        "");
    ASSERT_EQ(
        table.StoreEngine(Device(short_prefix, DeviceOwner("reused-5", 3))),
        "");
    verify_against_oracle("after storing on recycled slots");
}

TEST(Query, ConcurrentIngestAndQueryMatchesOracleAfterQuiescence) {
    for (const auto& profile :
         {TestProfile(), PickleProfile(), SglangProfile()}) {
        SCOPED_TRACE(profile.strategy + ":" + profile.algorithm);
        PrefixCacheTable table(0);
        const ContextKey context = TestContext();
        const auto tokens = Tokens(512);
        std::string err;
        auto strategy =
            mooncake::conductor::prefixindex::CreateHashStrategy(profile, &err);
        ASSERT_TRUE(strategy) << err;
        std::vector<HashBlock> blocks;
        ASSERT_EQ(strategy->Compute(context, tokens, std::nullopt, &blocks),
                  "");
        std::vector<ProjectedPrefix> prefixes;
        prefixes.reserve(blocks.size());
        for (const auto& b : blocks) prefixes.push_back(b.projected);

        for (int inst = 0; inst < 18; ++inst) {
            const std::string id = "inst-" + std::to_string(inst);
            for (int r = 0; r < 4; ++r) {
                auto reg = Registration(id, r);
                reg.profile = profile;
                RegisterOrFail(table, reg);
            }
        }

        // Pre-seed dedicated removal targets in both word 0 (slot 0) and
        // word 1 (slot 64) so we can verify actual concurrent removals took
        // effect in addition to overlapping writer store/remove cycles.
        ASSERT_EQ(table.StoreEngine(
                      Device(prefixes, DeviceOwner("inst-0", 0, "s-rem"))),
                  "");
        ASSERT_EQ(table.StoreEngine(
                      Device(prefixes, DeviceOwner("inst-16", 0, "s-rem"))),
                  "");

        std::barrier start_gate(4);
        std::atomic<bool> stop{false};
        std::atomic<int> removals_executed{0};

        auto writer = [&](int tid) {
            const std::string stream = "s-" + std::to_string(tid);
            start_gate.arrive_and_wait();
            // Remove the pre-seeded target owned by this writer (word 0 for
            // tid=0, word 1 for tid=1) concurrently with readers.
            const std::string rem_inst = tid == 0 ? "inst-0" : "inst-16";
            EXPECT_EQ(table.RemoveEngine(
                          Device(prefixes, DeviceOwner(rem_inst, 0, "s-rem"))),
                      "");
            removals_executed.fetch_add(1, std::memory_order_relaxed);

            // Visit all 72 (instance, rank) slots (gcd(37, 72) == 1) across
            // both writers to exercise multi-stream refcounting, and remove
            // prefixes that this writer stored 24 iterations earlier.
            for (int iter = 0; iter < 96; ++iter) {
                const int store_slot = (tid * 37 + iter) % 72;
                const int store_inst = store_slot / 4;
                const int store_rank = store_slot % 4;
                const size_t store_len =
                    1 + ((iter * 5 + tid) % prefixes.size());
                std::vector<ProjectedPrefix> store_slice(
                    prefixes.begin(), prefixes.begin() + store_len);
                auto store_mut =
                    Device(store_slice,
                           DeviceOwner("inst-" + std::to_string(store_inst),
                                       store_rank, stream));
                EXPECT_EQ(table.StoreEngine(store_mut), "");

                if (iter >= 24 && iter % 2 == 0) {
                    const int prev_iter = iter - 24;
                    const int rem_slot = (tid * 37 + prev_iter) % 72;
                    const int rem_inst_idx = rem_slot / 4;
                    const int rem_rank = rem_slot % 4;
                    const size_t rem_len =
                        1 + ((prev_iter * 5 + tid) % prefixes.size());
                    std::vector<ProjectedPrefix> rem_slice(
                        prefixes.begin(), prefixes.begin() + rem_len);
                    auto rem_mut = Device(
                        rem_slice,
                        DeviceOwner("inst-" + std::to_string(rem_inst_idx),
                                    rem_rank, stream));
                    EXPECT_EQ(table.RemoveEngine(rem_mut), "");
                    removals_executed.fetch_add(1, std::memory_order_relaxed);
                }
            }
        };

        auto reader = [&]() {
            start_gate.arrive_and_wait();
            while (!stop.load(std::memory_order_relaxed)) {
                auto res = table.Query(context, tokens);
                EXPECT_FALSE(res.empty());
                for (const auto& [inst, hit] : res) {
                    EXPECT_LE(hit.device, hit.cpu_local);
                    EXPECT_LE(hit.cpu_local, hit.cpu_share);
                    EXPECT_LE(hit.cpu_share, hit.disk);
                    EXPECT_EQ(hit.longest_match_tokens, hit.disk);
                }
            }
        };

        {
            std::jthread w1(writer, 0);
            std::jthread w2(writer, 1);
            std::jthread r1(reader);
            std::jthread r2(reader);
            w1.join();
            w2.join();
            stop.store(true, std::memory_order_relaxed);
            r1.join();
            r2.join();
        }

        EXPECT_GT(removals_executed.load(std::memory_order_relaxed), 72);
        if (auto p0 = PrefixCacheTableTestPeer::Presence(table, context,
                                                         prefixes.front())) {
            EXPECT_FALSE(
                p0->device_owners.contains(DeviceOwner("inst-0", 0, "s-rem")));
            EXPECT_FALSE(
                p0->device_owners.contains(DeviceOwner("inst-16", 0, "s-rem")));
        }
        EXPECT_EQ(table.Query(context, tokens),
                  ReferenceQuery(table, context, tokens));
    }
}

TEST(Query, ConcurrentTaggedRegistrationNeverProducesCrossFormatSaltedHit) {
    // Regression test: when a context starts with an undetected extra-key
    // format (defaulting to kUntagged) and a concurrent vLLM >= 0.31 engine
    // registers kTagged while a salted Query hashes unlocked, the query must
    // re-check extra_key_format under the final lock and never credit the
    // newly registered tagged engine with untagged blocks.
    const ContextKey context = TestContext();
    const std::string salt = "salt-race";
    const auto tokens = Tokens(1024);

    std::string err;
    auto untagged_strategy =
        mooncake::conductor::prefixindex::CreateHashStrategy(
            TestProfile(), &err,
            mooncake::conductor::prefixindex::HashDomain::kRaw, std::nullopt,
            VllmExtraKeyFormat::kUntagged);
    ASSERT_NE(untagged_strategy, nullptr) << err;
    std::vector<HashBlock> untagged_blocks;
    ASSERT_EQ(
        untagged_strategy->Compute(context, tokens, salt, &untagged_blocks),
        "");

    auto tagged_strategy = mooncake::conductor::prefixindex::CreateHashStrategy(
        TestProfile(), &err, mooncake::conductor::prefixindex::HashDomain::kRaw,
        std::nullopt, VllmExtraKeyFormat::kTagged);
    ASSERT_NE(tagged_strategy, nullptr) << err;
    std::vector<HashBlock> tagged_blocks;
    ASSERT_EQ(tagged_strategy->Compute(context, tokens, salt, &tagged_blocks),
              "");
    ASSERT_NE(untagged_blocks[0].projected, tagged_blocks[0].projected);

    for (int round = 0; round < 64; ++round) {
        PrefixCacheTable table(0);
        auto old_reg = Registration("old-engine", 0);
        old_reg.extra_key_format = std::nullopt;
        RegisterOrFail(table, old_reg);
        ASSERT_EQ(table.StoreEngine(Device({untagged_blocks[0].projected},
                                           DeviceOwner("old-engine", 0))),
                  "");
        ASSERT_EQ(table.StoreShared(Shared({untagged_blocks[0].projected},
                                           StorageTier::kCpuShare)),
                  "");

        std::barrier gate(3);
        std::atomic<bool> done{false};
        struct ScopeDone {
            std::atomic<bool>& flag;
            ~ScopeDone() { flag.store(true, std::memory_order_release); }
        };

        std::thread registrar([&] {
            ScopeDone signal_done{done};
            gate.arrive_and_wait();
            auto new_reg = Registration("new-tagged-engine", 0);
            new_reg.extra_key_format = VllmExtraKeyFormat::kTagged;
            RegisterOrFail(table, new_reg);
            ASSERT_EQ(
                table.StoreEngine(Device(
                    {tagged_blocks[0].projected, tagged_blocks[1].projected},
                    DeviceOwner("new-tagged-engine", 0))),
                "");
        });

        auto reader = [&] {
            gate.arrive_and_wait();
            do {
                const auto res = table.Query(context, tokens, salt);
                ASSERT_TRUE(res.contains("old-engine"));
                if (!res.contains("new-tagged-engine")) {
                    EXPECT_EQ(res.at("old-engine").device, 16);
                    EXPECT_EQ(res.at("old-engine").cpu_share, 16);
                } else {
                    // Post-registration snapshot is permanently kTagged: the
                    // untagged blocks on old-engine and cpu_share must NEVER
                    // match either engine.
                    EXPECT_EQ(res.at("old-engine").device, 0);
                    EXPECT_EQ(res.at("old-engine").cpu_share, 0);
                    EXPECT_EQ(res.at("old-engine").disk, 0);
                    const auto& tagged_hit = res.at("new-tagged-engine");
                    EXPECT_TRUE(tagged_hit.device == 0 ||
                                tagged_hit.device == 32);
                    EXPECT_EQ(tagged_hit.cpu_share, tagged_hit.device);
                    EXPECT_EQ(tagged_hit.disk, tagged_hit.device);
                }
            } while (!done.load(std::memory_order_acquire));
        };

        std::thread r1(reader);
        std::thread r2(reader);
        registrar.join();
        r1.join();
        r2.join();

        const auto final_res = table.Query(context, tokens, salt);
        ASSERT_TRUE(final_res.contains("new-tagged-engine"));
        EXPECT_EQ(final_res.at("old-engine").disk, 0);
        EXPECT_EQ(final_res.at("new-tagged-engine").device, 32);
    }
}

TEST(Query, LargeClusterHeapBitsetSparseRanksPartialBlocksAndEviction) {
    // Exercise >1024 slots (exceeding both kInlineWords=16 and
    // kInlineDepthSlots=128), sparse dp_rank values, empty queries, SGLang
    // partial blocks, and max_blocks_per_context capacity eviction.
    const ContextKey context = TestContext();
    constexpr std::array<int64_t, 4> kSparseRanks{0, 3, 7, 19};
    constexpr int kInstances = 260;  // 1040 slots -> 17 bitset words

    {
        PrefixCacheTable table(0);
        const auto tokens = Tokens(128);  // 8 full blocks of 16
        const auto prefixes = Hashes(tokens);
        ASSERT_EQ(prefixes.size(), 8u);

        for (int inst = 0; inst < kInstances; ++inst) {
            const std::string id = "node-" + std::to_string(inst);
            for (int64_t rank : kSparseRanks) {
                RegisterOrFail(table, Registration(id, rank));
            }
        }

        // Empty query returns zero-hit results for all 260 instances.
        const auto empty_hits = table.Query(context, {});
        EXPECT_EQ(empty_hits, ReferenceQuery(table, context, {}));
        ASSERT_EQ(empty_hits.size(), static_cast<size_t>(kInstances));

        // Populate varied multi-tier prefixes across word 0, mid words, and
        // word 16 (slot >= 1024).
        for (int inst : {0, 1, 15, 16, 63, 64, 128, 255, 256, 259}) {
            const std::string id = "node-" + std::to_string(inst);
            for (size_t r = 0; r < kSparseRanks.size(); ++r) {
                const int64_t rank = kSparseRanks[r];
                const size_t dev_len = 1 + ((inst + r) % 4);
                const size_t loc_len = std::min(prefixes.size(), dev_len + 2);
                const size_t dsk_len = std::min(prefixes.size(), loc_len + 2);
                std::vector<ProjectedPrefix> dev_p(prefixes.begin(),
                                                   prefixes.begin() + dev_len);
                std::vector<ProjectedPrefix> loc_p(prefixes.begin(),
                                                   prefixes.begin() + loc_len);
                std::vector<ProjectedPrefix> dsk_p(prefixes.begin(),
                                                   prefixes.begin() + dsk_len);
                ASSERT_EQ(
                    table.StoreEngine(Device(dev_p, DeviceOwner(id, rank))),
                    "");
                auto loc_m = Device(loc_p, DeviceOwner(id, rank));
                loc_m.tier = StorageTier::kCpuLocal;
                ASSERT_EQ(table.StoreEngine(loc_m), "");
                auto dsk_m = Device(dsk_p, DeviceOwner(id, rank));
                dsk_m.tier = StorageTier::kDisk;
                ASSERT_EQ(table.StoreEngine(dsk_m), "");
            }
        }
        // Shared cpu_share on first 5 blocks.
        std::vector<ProjectedPrefix> share_p(prefixes.begin(),
                                             prefixes.begin() + 5);
        ASSERT_EQ(table.StoreShared(Shared(share_p, StorageTier::kCpuShare)),
                  "");

        EXPECT_EQ(table.Query(context, tokens),
                  ReferenceQuery(table, context, tokens));
        for (const char* filter :
             {"node-0", "node-64", "node-256", "node-259", "absent"}) {
            EXPECT_EQ(
                table.Query(context, tokens, std::nullopt, std::string(filter)),
                ReferenceQuery(table, context, tokens, std::string(filter)));
        }

        // Cold miss (first block missing) with >1024 slots.
        auto miss_tokens = tokens;
        miss_tokens[0] ^= 0x5a5a;
        EXPECT_EQ(table.Query(context, miss_tokens),
                  ReferenceQuery(table, context, miss_tokens));
    }

    // SGLang partial block + max_blocks_per_context eviction across >64 slots.
    {
        PrefixCacheTable table(/*block_limit=*/12);
        const auto sglang_profile = SglangProfile();
        std::string err;
        auto strategy = mooncake::conductor::prefixindex::CreateHashStrategy(
            sglang_profile, &err);
        ASSERT_NE(strategy, nullptr) << err;

        // 53 tokens with block_size 16 -> 3 full blocks + 1 partial block (5).
        const auto tokens = Tokens(53);
        std::vector<HashBlock> blocks;
        ASSERT_EQ(strategy->Compute(context, tokens, std::nullopt, &blocks),
                  "");
        ASSERT_EQ(blocks.size(), 4u);
        std::vector<ProjectedPrefix> prefixes;
        for (const auto& b : blocks) prefixes.push_back(b.projected);

        for (int inst = 0; inst < 70; ++inst) {
            auto reg = Registration("sg-" + std::to_string(inst),
                                    inst % 2 == 0 ? 0 : 9);
            reg.profile = sglang_profile;
            reg.publisher_kind =
                mooncake::conductor::common::PublisherKind::kSglang;
            RegisterOrFail(table, reg);
        }

        // Trigger capacity eviction with unrelated prefixes first, then store
        // the queried partial-block prefix on both word 0 and word 1 endpoints.
        for (uint64_t p = 1000; p < 1030; ++p) {
            ASSERT_EQ(
                table.StoreEngine(Device({Prefix(p)}, DeviceOwner("sg-0", 0))),
                "");
        }
        ASSERT_EQ(table.StoreEngine(Device(prefixes, DeviceOwner("sg-0", 0))),
                  "");
        ASSERT_EQ(table.StoreEngine(Device(prefixes, DeviceOwner("sg-69", 9))),
                  "");

        const auto hits = table.Query(context, tokens);
        EXPECT_EQ(hits, ReferenceQuery(table, context, tokens));
        EXPECT_EQ(hits.at("sg-0").device, 53);
        EXPECT_EQ(hits.at("sg-69").device, 53);
        EXPECT_EQ(hits.at("sg-1").device, 0);
    }
}

TEST(TierSlotBitset, InlineMultiWordCrossTierAndTrailingTrim) {
    TierSlotBitset bits;
    EXPECT_TRUE(bits.Empty());
    EXPECT_EQ(bits.WordCount(), 0u);
    EXPECT_TRUE(bits.extra_words.empty());
    for (size_t tier = 0; tier < TierSlotBitset::kTierCount; ++tier) {
        EXPECT_FALSE(bits.HasAny(tier));
        EXPECT_FALSE(bits.Test(tier, 0));
        EXPECT_FALSE(bits.Test(tier, 255));
        EXPECT_EQ(bits.Word(tier, 0), 0u);
        EXPECT_EQ(bits.Word(tier, 4), 0u);
    }
    EXPECT_EQ(bits.Words(0), (TierSlotBitset::WordGroup{0, 0, 0}));
    EXPECT_EQ(bits.Words(4), (TierSlotBitset::WordGroup{0, 0, 0}));

    // Clearing out-of-range slots on an empty bitset is a safe no-op.
    bits.Clear(TierSlotBitset::kDevice, 512);
    bits.ClearAllTiers(512);
    EXPECT_TRUE(bits.Empty());
    EXPECT_TRUE(bits.extra_words.empty());

    // Slots < 64 stay inline with zero extra_words allocation and independent
    // per-tier masks.
    bits.Set(TierSlotBitset::kDevice, 0);
    bits.Set(TierSlotBitset::kCpuLocal, 1);
    bits.Set(TierSlotBitset::kDiskEngine, 63);
    EXPECT_FALSE(bits.Empty());
    EXPECT_TRUE(bits.extra_words.empty());
    EXPECT_EQ(bits.WordCount(), 1u);
    EXPECT_TRUE(bits.Test(TierSlotBitset::kDevice, 0));
    EXPECT_FALSE(bits.Test(TierSlotBitset::kCpuLocal, 0));
    EXPECT_FALSE(bits.Test(TierSlotBitset::kDiskEngine, 0));
    EXPECT_TRUE(bits.Test(TierSlotBitset::kCpuLocal, 1));
    EXPECT_TRUE(bits.Test(TierSlotBitset::kDiskEngine, 63));
    EXPECT_EQ(bits.Word(TierSlotBitset::kDevice, 0), uint64_t{1} << 0);
    EXPECT_EQ(bits.Word(TierSlotBitset::kCpuLocal, 0), uint64_t{1} << 1);
    EXPECT_EQ(bits.Word(TierSlotBitset::kDiskEngine, 0), uint64_t{1} << 63);
    EXPECT_EQ(bits.Words(0),
              (TierSlotBitset::WordGroup{uint64_t{1} << 0, uint64_t{1} << 1,
                                         uint64_t{1} << 63}));
    for (size_t tier = 0; tier < TierSlotBitset::kTierCount; ++tier) {
        EXPECT_TRUE(bits.HasAny(tier));
    }

    // Slots >= 64 allocate interleaved overflow words (word 1: 64..127,
    // word 2: 128..191, word 3: 192..255).
    bits.Set(TierSlotBitset::kDevice, 64);
    bits.Set(TierSlotBitset::kCpuLocal, 130);
    bits.Set(TierSlotBitset::kDevice, 255);
    bits.Set(TierSlotBitset::kDiskEngine, 255);
    EXPECT_EQ(bits.extra_words.size(), 3u);
    EXPECT_EQ(bits.WordCount(), 4u);
    EXPECT_EQ(bits.Words(1),
              (TierSlotBitset::WordGroup{uint64_t{1} << 0, 0, 0}));
    EXPECT_EQ(bits.Words(2),
              (TierSlotBitset::WordGroup{0, uint64_t{1} << 2, 0}));
    EXPECT_EQ(bits.Words(3), (TierSlotBitset::WordGroup{uint64_t{1} << 63, 0,
                                                        uint64_t{1} << 63}));
    EXPECT_EQ(bits.Words(4), (TierSlotBitset::WordGroup{0, 0, 0}));

    // Clearing word 2 while word 3 is still non-zero does not trim extra_words.
    bits.Clear(TierSlotBitset::kCpuLocal, 130);
    EXPECT_FALSE(bits.Test(TierSlotBitset::kCpuLocal, 130));
    EXPECT_EQ(bits.extra_words.size(), 3u);

    // Clearing one tier of word 3 keeps word 3 alive while disk tier holds it.
    bits.Clear(TierSlotBitset::kDevice, 255);
    EXPECT_FALSE(bits.Test(TierSlotBitset::kDevice, 255));
    EXPECT_TRUE(bits.Test(TierSlotBitset::kDiskEngine, 255));
    EXPECT_EQ(bits.extra_words.size(), 3u);

    // Clearing the last bit in word 3 trims both word 3 and the now-trailing
    // zero word 2, leaving only word 1.
    bits.Clear(TierSlotBitset::kDiskEngine, 255);
    EXPECT_FALSE(bits.Test(TierSlotBitset::kDiskEngine, 255));
    EXPECT_EQ(bits.extra_words.size(), 1u);
    EXPECT_EQ(bits.WordCount(), 2u);
    EXPECT_TRUE(bits.Test(TierSlotBitset::kDevice, 64));

    // ClearAllTiers on the last overflow word trims extra_words back to empty.
    bits.Set(TierSlotBitset::kCpuLocal, 64);
    bits.Set(TierSlotBitset::kDiskEngine, 64);
    bits.ClearAllTiers(64);
    EXPECT_TRUE(bits.extra_words.empty());
    EXPECT_EQ(bits.WordCount(), 1u);
    EXPECT_FALSE(bits.Test(TierSlotBitset::kDevice, 64));
    EXPECT_FALSE(bits.Test(TierSlotBitset::kCpuLocal, 64));
    EXPECT_FALSE(bits.Test(TierSlotBitset::kDiskEngine, 64));

    // Clearing remaining inline bits restores full emptiness.
    bits.Clear(TierSlotBitset::kDevice, 0);
    EXPECT_FALSE(bits.HasAny(TierSlotBitset::kDevice));
    EXPECT_TRUE(bits.HasAny(TierSlotBitset::kCpuLocal));
    EXPECT_TRUE(bits.HasAny(TierSlotBitset::kDiskEngine));
    bits.Clear(TierSlotBitset::kCpuLocal, 1);
    bits.ClearAllTiers(63);
    EXPECT_TRUE(bits.Empty());
    EXPECT_EQ(bits.WordCount(), 0u);
    for (size_t tier = 0; tier < TierSlotBitset::kTierCount; ++tier) {
        EXPECT_FALSE(bits.HasAny(tier));
    }
}

TEST(Query, ScaleDownCompactsEngineSlotsAndRecyclesLowestFreeSlot) {
    const ContextKey context = TestContext();
    const auto tokens = Tokens(128);  // 8 blocks of 16 tokens
    const auto prefixes = Hashes(tokens);
    ASSERT_EQ(prefixes.size(), 8u);

    // Standard context: scale up past 128 slots (200 endpoints), unregister
    // down to 1 and then 0 endpoints, and verify slot compaction, overflow
    // bitset trimming, lowest-slot recycling, and exact oracle equivalence.
    {
        PrefixCacheTable table(0);
        // inst-0 has 4 ranks (slots 0..3); inst-1..inst-196 have rank 0
        // (slots 4..199).
        for (int rank = 0; rank < 4; ++rank) {
            RegisterOrFail(table, Registration("inst-0", rank));
        }
        for (int inst = 1; inst <= 196; ++inst) {
            RegisterOrFail(table,
                           Registration("inst-" + std::to_string(inst), 0));
        }
        auto slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->next_engine_slot, 200u);
        EXPECT_TRUE(slots->free_engine_slots.empty());
        EXPECT_EQ(slots->instance_rank_slots.at("inst-196").at(0), 199u);

        // Populate blocks across slot 0, slot 1, slot 103 (inst-100), and
        // slot 199 (inst-196) so overflow extra_words are allocated.
        ASSERT_EQ(
            table.StoreEngine(Device({prefixes[0], prefixes[1], prefixes[2]},
                                     DeviceOwner("inst-0", 0))),
            "");
        auto loc_slot1 =
            Device({prefixes[0], prefixes[1]}, DeviceOwner("inst-0", 1));
        loc_slot1.tier = StorageTier::kCpuLocal;
        ASSERT_EQ(table.StoreEngine(loc_slot1), "");
        auto dsk_slot103 =
            Device({prefixes[0], prefixes[1], prefixes[2], prefixes[3]},
                   DeviceOwner("inst-100", 0));
        dsk_slot103.tier = StorageTier::kDisk;
        ASSERT_EQ(table.StoreEngine(dsk_slot103), "");
        ASSERT_EQ(
            table.StoreEngine(Device(prefixes, DeviceOwner("inst-196", 0))),
            "");
        ASSERT_EQ(
            table.StoreShared(Shared({prefixes[0]}, StorageTier::kCpuShare)),
            "");

        EXPECT_EQ(PrefixCacheTableTestPeer::BlockExtraWords(table, context,
                                                            prefixes[0]),
                  std::optional<size_t>{3u});
        EXPECT_EQ(table.Query(context, tokens),
                  ReferenceQuery(table, context, tokens));

        // Unregister single interior ranks first: next_engine_slot stays 200
        // and free_engine_slots tracks the freed slots in ascending order.
        ASSERT_EQ(table.Unregister(context, "inst-0", 1), "");
        ASSERT_EQ(table.Unregister(context, "inst-100", 0), "");
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->next_engine_slot, 200u);
        EXPECT_EQ(slots->free_engine_slots, (std::set<uint32_t>{1u, 103u}));

        // Unregister all remaining ranks above slot 0: trailing free slots
        // 1..199 must compact back down to next_engine_slot == 1.
        for (int rank = 2; rank < 4; ++rank) {
            ASSERT_EQ(table.Unregister(context, "inst-0", rank), "");
        }
        for (int inst = 1; inst <= 196; ++inst) {
            if (inst == 100) continue;
            ASSERT_EQ(
                table.Unregister(context, "inst-" + std::to_string(inst), 0),
                "");
        }
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->next_engine_slot, 1u);
        EXPECT_TRUE(slots->free_engine_slots.empty());
        // Slot 199 was cleared from prefixes[0], trimming extra_words to 0.
        EXPECT_EQ(PrefixCacheTableTestPeer::BlockExtraWords(table, context,
                                                            prefixes[0]),
                  std::optional<size_t>{0u});
        EXPECT_EQ(table.Query(context, tokens),
                  ReferenceQuery(table, context, tokens));

        // Re-registering gets slot 1 (NOT 199).
        RegisterOrFail(table, Registration("inst-reborn", 0));
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->instance_rank_slots.at("inst-reborn").at(0), 1u);
        EXPECT_EQ(slots->next_engine_slot, 2u);
        EXPECT_TRUE(slots->free_engine_slots.empty());

        // Unregister slot 0 while slot 1 stays alive, then re-register: must
        // recycle lowest free slot 0 (NOT allocate slot 2).
        ASSERT_EQ(table.Unregister(context, "inst-0", 0), "");
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->next_engine_slot, 2u);
        EXPECT_EQ(slots->free_engine_slots, (std::set<uint32_t>{0u}));

        RegisterOrFail(table, Registration("inst-lowest", 0));
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->instance_rank_slots.at("inst-lowest").at(0), 0u);
        EXPECT_EQ(slots->next_engine_slot, 2u);
        EXPECT_TRUE(slots->free_engine_slots.empty());

        // No stale device hits from old inst-0 on recycled slot 0.
        ASSERT_EQ(table.StoreEngine(Device({prefixes[0], prefixes[1]},
                                           DeviceOwner("inst-reborn", 0))),
                  "");
        EXPECT_EQ(table.Query(context, tokens),
                  ReferenceQuery(table, context, tokens));

        // Unregister every remaining endpoint: next_engine_slot compacts to 0.
        ASSERT_EQ(table.Unregister(context, "inst-reborn", 0), "");
        ASSERT_EQ(table.Unregister(context, "inst-lowest", 0), "");
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->next_engine_slot, 0u);
        EXPECT_TRUE(slots->free_engine_slots.empty());

        // Fresh registration after full drain starts cleanly at slot 0.
        RegisterOrFail(table, Registration("inst-fresh", 0));
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->instance_rank_slots.at("inst-fresh").at(0), 0u);
        EXPECT_EQ(slots->next_engine_slot, 1u);
        EXPECT_EQ(table.Query(context, tokens),
                  ReferenceQuery(table, context, tokens));
    }

    // Whole-instance multi-rank unregister and lowest-slot recycling across
    // multiple interior holes.
    {
        PrefixCacheTable table(0);
        for (const char* inst : {"inst-a", "inst-b", "inst-c"}) {
            for (int rank = 0; rank < 4; ++rank) {
                RegisterOrFail(table, Registration(inst, rank));
            }
        }
        // Unregister all ranks of inst-a (slots 0..3) and single rank 1 of
        // inst-b (slot 5).
        for (int rank = 0; rank < 4; ++rank) {
            ASSERT_EQ(table.Unregister(context, "inst-a", rank), "");
        }
        ASSERT_EQ(table.Unregister(context, "inst-b", 1), "");
        auto slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->next_engine_slot, 12u);
        EXPECT_EQ(slots->free_engine_slots,
                  (std::set<uint32_t>{0u, 1u, 2u, 3u, 5u}));

        // Unregister all ranks of inst-c (slots 8..11): trims trailing slots
        // 8..11 down to next_engine_slot == 8.
        for (int rank = 0; rank < 4; ++rank) {
            ASSERT_EQ(table.Unregister(context, "inst-c", rank), "");
        }
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->next_engine_slot, 8u);
        EXPECT_EQ(slots->free_engine_slots,
                  (std::set<uint32_t>{0u, 1u, 2u, 3u, 5u}));

        // Re-registering must pick lowest free slots (0, 1) rather than LIFO.
        RegisterOrFail(table, Registration("inst-new", 0));
        RegisterOrFail(table, Registration("inst-new", 1));
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->instance_rank_slots.at("inst-new").at(0), 0u);
        EXPECT_EQ(slots->instance_rank_slots.at("inst-new").at(1), 1u);
        EXPECT_EQ(slots->free_engine_slots, (std::set<uint32_t>{2u, 3u, 5u}));

        // Unregister remaining ranks of inst-b (slots 4, 6, 7): trailing slots
        // 2..7 all compact away, leaving next_engine_slot == 2.
        for (int rank : {0, 2, 3}) {
            ASSERT_EQ(table.Unregister(context, "inst-b", rank), "");
        }
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->next_engine_slot, 2u);
        EXPECT_TRUE(slots->free_engine_slots.empty());
    }

    // Hybrid context Unregister path also trims trailing free slots and
    // recycles the lowest free slot.
    {
        PrefixCacheTable table(0);
        auto layout = std::make_shared<CacheLayout>();
        layout->id = "hybrid-slot-trim";
        layout->hash_unit_tokens = 16;
        layout->alignment_tokens = 16;
        CacheGroupLayout dense;
        dense.id = "full";
        dense.match = MatchPolicy::kDense;
        dense.block_tokens = 16;
        dense.alignment_tokens = 16;
        layout->groups.push_back(dense);

        auto hybrid_reg = [&](const std::string& inst, int64_t rank) {
            auto reg = Registration(inst, rank);
            reg.layout = layout;
            return reg;
        };
        for (int inst = 0; inst < 150; ++inst) {
            RegisterOrFail(table, hybrid_reg("hyb-" + std::to_string(inst), 0));
        }
        ASSERT_EQ(table.Unregister(context, "hyb-0", 0), "");
        for (int inst = 2; inst < 150; ++inst) {
            ASSERT_EQ(
                table.Unregister(context, "hyb-" + std::to_string(inst), 0),
                "");
        }
        auto slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->next_engine_slot, 2u);
        EXPECT_EQ(slots->free_engine_slots, (std::set<uint32_t>{0u}));

        RegisterOrFail(table, hybrid_reg("hyb-reborn", 0));
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->instance_rank_slots.at("hyb-reborn").at(0), 0u);
        EXPECT_EQ(slots->next_engine_slot, 2u);
        EXPECT_TRUE(slots->free_engine_slots.empty());

        ASSERT_EQ(table.Unregister(context, "hyb-1", 0), "");
        ASSERT_EQ(table.Unregister(context, "hyb-reborn", 0), "");
        slots = PrefixCacheTableTestPeer::Slots(table, context);
        ASSERT_TRUE(slots.has_value());
        EXPECT_EQ(slots->next_engine_slot, 0u);
        EXPECT_TRUE(slots->free_engine_slots.empty());
    }
}

}  // namespace
