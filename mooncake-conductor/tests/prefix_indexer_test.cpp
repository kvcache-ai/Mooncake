#include <gtest/gtest.h>

#include <algorithm>
#include <array>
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

#include "conductor/prefixindex/hash_strategy.h"
#include "conductor/prefixindex/prefix_indexer.h"
#include "prefix_indexer_test_peer.h"
#include "test_fixtures.h"

namespace {

using mooncake::conductor::common::PublisherKind;
using mooncake::conductor::prefixindex::BlockPresenceSnapshot;
using mooncake::conductor::prefixindex::CacheHitResult;
using mooncake::conductor::prefixindex::ContextKey;
using mooncake::conductor::prefixindex::EngineClear;
using mooncake::conductor::prefixindex::EngineMutation;
using mooncake::conductor::prefixindex::EngineOwner;
using mooncake::conductor::prefixindex::EngineRegistration;
using mooncake::conductor::prefixindex::HashBlock;
using mooncake::conductor::prefixindex::HashProfile;
using mooncake::conductor::prefixindex::PrefixCacheTable;
using mooncake::conductor::prefixindex::PrefixCacheTableSnapshot;
using mooncake::conductor::prefixindex::PrefixCacheTableTestPeer;
using mooncake::conductor::prefixindex::ProjectedPrefix;
using mooncake::conductor::prefixindex::RankCacheHitResult;
using mooncake::conductor::prefixindex::SharedClear;
using mooncake::conductor::prefixindex::SharedMutation;
using mooncake::conductor::prefixindex::SharedObjectOwner;
using mooncake::conductor::prefixindex::StorageTier;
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

// Within a single worker and KV cache group, vLLM's BlockPool can hold
// multiple physical device blocks with the same hash and emits one
// BlockRemoved per evicted physical copy. Evicting one copy must not drop a
// shared prefix whose other physical copy is still resident.
TEST(Query, VllmDeviceDuplicateHashSurvivesEvictionOfOneCopy) {
    PrefixCacheTable table;
    const ContextKey context = TestContext(128);
    auto registration = Registration();
    registration.context = context;
    registration.effective_block_size = context.block_size;
    RegisterOrFail(table, registration);

    // Two 34-block prompts (4,352 tokens each) share block 0 and diverge
    // afterwards. Replaying both stores announces block 0 twice on the same
    // worker, mirroring two physical device blocks with the same hash.
    const std::vector<int32_t> tokens_a = Tokens(34 * 128);
    std::vector<int32_t> tokens_b = tokens_a;
    for (size_t i = 128; i < tokens_b.size(); ++i) {
        tokens_b[i] = 100000 + static_cast<int32_t>(i);
    }

    auto compute_hashes = [&](const std::vector<int32_t>& tokens)
        -> std::vector<ProjectedPrefix> {
        std::string error;
        auto strategy = mooncake::conductor::prefixindex::CreateHashStrategy(
            TestProfile(), &error);
        EXPECT_NE(strategy, nullptr) << error;
        if (!strategy) return {};
        std::vector<HashBlock> blocks;
        EXPECT_EQ(strategy->Compute(context, tokens, std::nullopt, &blocks),
                  "");
        std::vector<ProjectedPrefix> projected;
        projected.reserve(blocks.size());
        for (const auto& block : blocks) {
            projected.push_back(block.projected);
        }
        return projected;
    };
    const auto ha = compute_hashes(tokens_a);
    const auto hb = compute_hashes(tokens_b);
    ASSERT_EQ(ha.size(), 34u);
    ASSERT_EQ(hb.size(), 34u);
    ASSERT_EQ(ha[0], hb[0]);
    ASSERT_NE(ha[1], hb[1]);

    auto make_device = [&](const std::vector<ProjectedPrefix>& prefixes) {
        return EngineMutation{.context = context,
                              .prefixes = prefixes,
                              .owner = DeviceOwner(),
                              .effective_block_size = context.block_size,
                              .cache_group = 0,
                              .tier = StorageTier::kDevice};
    };
    const auto store_a = make_device(ha);
    const auto store_b = make_device(hb);

    ASSERT_EQ(table.StoreEngine(store_a), "");
    ASSERT_EQ(table.StoreEngine(store_b), "");
    EXPECT_EQ(table.Query(context, tokens_b).at("instance-a").device, 4352);

    // Evict prompt A's physical blocks: block 0 still has prompt B's copy, so
    // prompt B retains all 4,352 cached tokens while prompt A falls back to the
    // shared first block (128 tokens).
    ASSERT_EQ(table.RemoveEngine(store_a), "");
    EXPECT_EQ(table.Query(context, tokens_b).at("instance-a").device, 4352);
    EXPECT_EQ(table.Query(context, tokens_a).at("instance-a").device, 128);

    // Evict prompt B's physical blocks as well: the last copy of block 0 leaves
    // the index and both prompts report zero cached tokens.
    ASSERT_EQ(table.RemoveEngine(store_b), "");
    EXPECT_EQ(table.Query(context, tokens_b).at("instance-a").device, 0);
    EXPECT_EQ(table.Query(context, tokens_a).at("instance-a").device, 0);
    EXPECT_TRUE(PrefixCacheTableTestPeer::Snapshot(table)
                    .contexts.at(context)
                    .blocks.empty());
}

// A vLLM owner's device announcement count must not outlive its ownership:
// after ClearEngine or Unregister drops the owner, a fresh store and single
// removal leave no device owner. Extra or unknown removals must not underflow.
TEST(Mutations, VllmDeviceCountsResetWhenOwnershipIsDropped) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration());
    const auto hashes = Hashes(Tokens(16));
    ASSERT_EQ(hashes.size(), 1u);
    const auto device = Device(hashes);
    // A disk copy keeps the block entry alive across every lifecycle step.
    ASSERT_EQ(table.StoreShared(Shared(hashes, StorageTier::kDisk)), "");
    auto announce_twice = [&] {
        ASSERT_EQ(table.StoreEngine(device), "");
        ASSERT_EQ(table.StoreEngine(device), "");
    };
    auto store_and_remove_leave_no_owner = [&](const char* after) {
        SCOPED_TRACE(after);
        ASSERT_EQ(table.StoreEngine(device), "");
        ASSERT_EQ(table.RemoveEngine(device), "");
        EXPECT_TRUE(Presence(table, hashes[0]).device_owners.empty());
    };

    auto clear_all = ClearFor(device.owner);
    clear_all.tier = std::nullopt;
    announce_twice();
    ASSERT_EQ(table.ClearEngine(clear_all), "");
    store_and_remove_leave_no_owner("ClearEngine(all)");

    auto clear_device = ClearFor(device.owner);
    clear_device.tier = StorageTier::kDevice;
    announce_twice();
    ASSERT_EQ(table.ClearEngine(clear_device), "");
    store_and_remove_leave_no_owner("ClearEngine(kDevice)");

    announce_twice();
    ASSERT_EQ(table.Unregister(TestContext(), "instance-a", 0), "");
    RegisterOrFail(table, Registration());
    store_and_remove_leave_no_owner("Unregister");

    // Removing an absent owner or removing past zero must be a safe no-op.
    ASSERT_EQ(table.RemoveEngine(
                  Device(hashes, DeviceOwner("instance-b", 0, "stream-b"))),
              "");
    ASSERT_EQ(table.RemoveEngine(device), "");
    store_and_remove_leave_no_owner("ExtraRemove");
}

TEST(Mutations, VllmDeviceCountsStayIndependentAcrossOwnersAndTiers) {
    PrefixCacheTable table;
    RegisterOrFail(table, Registration("instance-a", 0));
    RegisterOrFail(table, Registration("instance-a", 1));
    const auto hashes = Hashes(Tokens(16));
    ASSERT_EQ(hashes.size(), 1u);
    const auto rank0 = DeviceOwner("instance-a", 0, "stream-0");
    const auto rank1 = DeviceOwner("instance-a", 1, "stream-1");
    const auto dev0 = Device(hashes, rank0);
    const auto dev1 = Device(hashes, rank1);
    auto cpu0 = Device(hashes, rank0);
    cpu0.tier = StorageTier::kCpuLocal;

    ASSERT_EQ(table.StoreEngine(dev0), "");
    ASSERT_EQ(table.StoreEngine(dev0), "");
    ASSERT_EQ(table.StoreEngine(dev0), "");
    ASSERT_EQ(table.StoreEngine(dev1), "");
    ASSERT_EQ(table.StoreEngine(cpu0), "");

    // Suppressing vLLM cpu_local via shared CPU must not alter device counts.
    const auto shared = Shared(hashes, StorageTier::kCpuShare);
    ASSERT_EQ(table.StoreShared(shared), "");
    EXPECT_TRUE(Presence(table, hashes[0]).cpu_local_owners.empty());
    ASSERT_EQ(table.RemoveEngine(dev0), "");
    ASSERT_EQ(table.RemoveEngine(dev0), "");
    EXPECT_EQ(Presence(table, hashes[0]).device_owners,
              (std::set<EngineOwner>{rank0, rank1}));

    // Single removal of rank1 removes rank1 while rank0 remains at count 1.
    ASSERT_EQ(table.RemoveEngine(dev1), "");
    EXPECT_EQ(Presence(table, hashes[0]).device_owners,
              (std::set<EngineOwner>{rank0}));

    // Third removal of rank0 clears rank0 from device_owners.
    ASSERT_EQ(table.RemoveEngine(dev0), "");
    EXPECT_TRUE(Presence(table, hashes[0]).device_owners.empty());
}

TEST(Mutations, SglangDeviceDuplicateStoreAndRemoveRemainIdempotent) {
    PrefixCacheTable table;
    auto registration = Registration("instance-a", 0, PublisherKind::kSglang);
    registration.profile = SglangProfile();
    RegisterOrFail(table, registration);
    const auto tokens = Tokens(32);
    const auto hashes = SglangHashes(tokens);
    ASSERT_EQ(hashes.size(), 2u);
    const auto device = Device(hashes);

    ASSERT_EQ(table.StoreEngine(device), "");
    ASSERT_EQ(table.StoreEngine(device), "");
    EXPECT_EQ(table.Query(TestContext(), tokens).at("instance-a").device, 32);

    // SGLang retains set semantics: a single removal drops the owner.
    ASSERT_EQ(table.RemoveEngine(device), "");
    EXPECT_EQ(table.Query(TestContext(), tokens).at("instance-a").device, 0);
    EXPECT_TRUE(PrefixCacheTableTestPeer::Snapshot(table)
                    .contexts.at(TestContext())
                    .blocks.empty());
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

}  // namespace
