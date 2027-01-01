#include <gtest/gtest.h>
#include <json/json.h>
#include <ylt/coro_http/coro_http_server.hpp>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <limits>
#include <memory>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

#include "conductor/kvevent/conductor_service.h"
#include "conductor/kvevent/config.h"
#include "conductor/kvevent/engine_version.h"
#include "conductor/kvevent/event_manager.h"
#include "conductor/prefixindex/cache_layout.h"
#include "conductor/prefixindex/hash_strategy.h"
#include "conductor/prefixindex/hybrid_index.h"
#include "conductor/prefixindex/layout_parser.h"
#include "conductor/zmq/msg_decoder.h"
#include "event_manager_test_peer.h"
#include "prefix_indexer_test_peer.h"
#include "test_fixtures.h"

namespace mooncake::conductor {
namespace {

using namespace prefixindex;
using common::PublisherKind;
using kvevent::EventManager;
using kvevent::KVEventHandler;

ContextKey Context() { return {"default", "hybrid-model", "", 16}; }

HashProfile Profile(bool sglang = false) {
    common::HashProfileConfig config{sglang ? "sglang" : "vllm_v1",
                                     sglang ? "sha256_raw" : "sha256_cbor", "0",
                                     sglang ? "first64_be" : "low64_be"};
    HashProfile profile;
    EXPECT_EQ(ResolveHashProfile(config, &profile), "");
    return profile;
}

std::vector<int32_t> Tokens(size_t count = 160) {
    std::vector<int32_t> tokens(count);
    std::iota(tokens.begin(), tokens.end(), 1);
    return tokens;
}

std::vector<HashBlock> Hashes(const HashProfile& profile = Profile(),
                              HashDomain domain = HashDomain::kRaw,
                              std::optional<std::string> salt = std::nullopt) {
    std::vector<HashBlock> blocks;
    std::string error;
    auto strategy = CreateHashStrategy(profile, &error, domain);
    EXPECT_NE(strategy, nullptr) << error;
    if (strategy)
        EXPECT_EQ(strategy->Compute(Context(), Tokens(), salt, &blocks), "");
    return blocks;
}

CacheGroupLayout Group(const std::string& id, MatchPolicy policy,
                       int64_t span = 16, int64_t window = 0) {
    CacheGroupLayout group;
    group.id = id;
    group.match = policy;
    group.block_tokens = span;
    group.alignment_tokens = span;
    group.window_tokens = window;
    return group;
}

std::shared_ptr<const CacheLayout> Layout(
    std::vector<CacheGroupLayout> groups = {
        Group("full", MatchPolicy::kDense),
        Group("state", MatchPolicy::kCheckpoint)}) {
    auto layout = std::make_shared<CacheLayout>();
    layout->id = "hybrid";
    layout->hash_unit_tokens = 16;
    layout->alignment_tokens = 16;
    layout->groups = std::move(groups);
    EXPECT_EQ(ValidateCacheLayout(*layout), "");
    return layout;
}

EngineRegistration Registration(std::shared_ptr<const CacheLayout> layout,
                                const std::string& instance = "p0",
                                int64_t rank = 0,
                                HashProfile profile = Profile()) {
    return {.context = Context(),
            .profile = std::move(profile),
            .instance_id = instance,
            .dp_rank = rank,
            .effective_block_size = 16,
            .layout = std::move(layout),
            .readable_domains = {"pool"}};
}

GroupMutation Engine(size_t group, std::initializer_list<size_t> endpoints,
                     StorageTier tier = StorageTier::kDevice,
                     const std::string& instance = "p0", int64_t rank = 0) {
    GroupMutation mutation{
        .context = Context(),
        .group = group,
        .tier = tier,
        .owner = EngineOwner{"stream-" + instance + "-" + std::to_string(rank),
                             instance, rank}};
    const auto hashes = Hashes();
    for (auto end : endpoints)
        mutation.prefixes.push_back(hashes.at(end / 16 - 1).projected);
    return mutation;
}

GroupMutation Shared(size_t group, size_t endpoint, size_t part,
                     const std::string& object,
                     const std::string& replica = "copy-a") {
    GroupMutation mutation{
        .context = Context(),
        .group = group,
        .part = part,
        .tier = StorageTier::kCpuShare,
        .owner = SharedObjectOwner{"store", "backend", object},
        .storage_domain = "pool",
        .replica = replica};
    mutation.prefixes = {Hashes().at(endpoint / 16 - 1).projected};
    return mutation;
}

CacheHitResult Query(const PrefixCacheTable& table,
                     const std::string& instance = "p0") {
    const auto result = table.Query(Context(), Tokens());
    EXPECT_TRUE(result.contains(instance));
    return result.contains(instance) ? result.at(instance) : CacheHitResult{};
}

void StoreFull(PrefixCacheTable& table) {
    ASSERT_EQ(table.StoreGrouped(
                  Engine(0, {16, 32, 48, 64, 80, 96, 112, 128, 144, 160})),
              "");
}

TEST(SpecialKV, CheckpointNeedsOnlyEndpointAndRemovalPreservesFullGroup) {
    PrefixCacheTable table;
    ASSERT_TRUE(table.Register(Registration(Layout())).error.empty());
    StoreFull(table);
    EXPECT_EQ(Query(table).device, 0);
    ASSERT_EQ(table.StoreGrouped(Engine(1, {160})), "");
    EXPECT_EQ(Query(table).device, 160);
    ASSERT_EQ(table.RemoveGrouped(Engine(1, {160})), "");
    EXPECT_EQ(Query(table).device, 0);
    ASSERT_EQ(table.StoreGrouped(Engine(1, {64})), "");
    EXPECT_EQ(Query(table).device, 64);
}

TEST(SpecialKV, ColdProbeRespectsDenseStrideAndReadableOwners) {
    PrefixCacheTable table;
    const auto layout = Layout({Group("full", MatchPolicy::kDense, 32),
                                Group("state", MatchPolicy::kCheckpoint)});
    ASSERT_TRUE(table.Register(Registration(layout)).error.empty());
    ASSERT_TRUE(table.Register(Registration(layout, "p1")).error.empty());
    EXPECT_EQ(Query(table).disk, 0);
    // A later checkpoint cannot recover a missing first dense block.
    ASSERT_EQ(table.StoreGrouped(Engine(1, {64})), "");
    EXPECT_EQ(Query(table).disk, 0);
    ASSERT_EQ(table.StoreGrouped(Engine(0, {32}, StorageTier::kDevice, "p1")),
              "");
    ASSERT_EQ(table.StoreGrouped(Engine(1, {32}, StorageTier::kDevice, "p1")),
              "");
    EXPECT_EQ(Query(table, "p1").device, 32);
    EXPECT_EQ(
        table.Query(Context(), Tokens(), std::nullopt, "p0").at("p0").disk, 0);
    EXPECT_EQ(table.Query(Context(), Tokens(16)).at("p1").disk, 0);
    auto unrelated = Tokens();
    unrelated.front() = 9000;
    EXPECT_EQ(table.Query(Context(), unrelated).at("p1").disk, 0);
}

TEST(SpecialKV, JointBoundaryIsNotMinimumOfIndependentMaxima) {
    PrefixCacheTable table;
    const auto layout = Layout({Group("full", MatchPolicy::kDense),
                                Group("state", MatchPolicy::kCheckpoint),
                                Group("window", MatchPolicy::kWindow, 16, 33)});
    ASSERT_TRUE(table.Register(Registration(layout)).error.empty());
    StoreFull(table);
    ASSERT_EQ(table.StoreGrouped(Engine(1, {64, 160})), "");
    ASSERT_EQ(table.StoreGrouped(Engine(2, {48, 64, 112, 128})), "");
    EXPECT_EQ(Query(table).device, 64);
}

TEST(SpecialKV, WindowCanRecoverAfterAnEarlierHole) {
    PrefixCacheTable table;
    ASSERT_TRUE(table
                    .Register(Registration(Layout(
                        {Group("window", MatchPolicy::kWindow, 16, 33)})))
                    .error.empty());
    ASSERT_EQ(table.StoreGrouped(Engine(0, {48, 64})), "");
    EXPECT_EQ(Query(table).device, 64);
    ASSERT_EQ(table.RemoveGrouped(Engine(0, {48})), "");
    EXPECT_EQ(Query(table).device, 0);
    ASSERT_EQ(table.StoreGrouped(Engine(0, {144, 160})), "");
    EXPECT_EQ(Query(table).device, 160);
}

TEST(SpecialKV, FourTiersAreCumulativeAndLocalOwnersDoNotMix) {
    PrefixCacheTable table;
    const auto layout = Layout();
    ASSERT_TRUE(table.Register(Registration(layout)).error.empty());
    ASSERT_TRUE(table.Register(Registration(layout, "p1")).error.empty());
    StoreFull(table);
    ASSERT_EQ(table.StoreGrouped(Engine(1, {32})), "");
    ASSERT_EQ(table.StoreGrouped(Engine(1, {64}, StorageTier::kCpuLocal)), "");
    ASSERT_EQ(table.StoreGrouped(Shared(1, 128, 0, "checkpoint")), "");
    auto disk = Shared(1, 160, 0, "disk-checkpoint");
    disk.tier = StorageTier::kDisk;
    ASSERT_EQ(table.StoreGrouped(disk), "");
    const auto hit = Query(table);
    EXPECT_EQ(hit.rank_matches.at(0), (RankCacheHitResult{32, 64, 128, 160}));
    EXPECT_EQ(Query(table, "p1").disk, 0);
    EXPECT_EQ(table.Query(Context(), Tokens(), std::nullopt, "absent").size(),
              0u);
}

TEST(SpecialKV, RequiredPartsAreAndAndCompleteCopiesAreOr) {
    auto state = Group("state", MatchPolicy::kCheckpoint);
    state.parts = {"k", "v"};
    PrefixCacheTable table;
    ASSERT_TRUE(table
                    .Register(Registration(
                        Layout({Group("full", MatchPolicy::kDense), state})))
                    .error.empty());
    StoreFull(table);
    const auto key = Shared(1, 160, 0, "k");
    const auto value = Shared(1, 160, 1, "v");
    ASSERT_EQ(table.StoreGrouped(key), "");
    EXPECT_EQ(Query(table).cpu_share, 0);
    ASSERT_EQ(table.StoreGrouped(value), "");
    EXPECT_EQ(Query(table).cpu_share, 160);
    ASSERT_EQ(table.StoreGrouped(Shared(1, 160, 0, "k-b", "copy-b")), "");
    EXPECT_EQ(Query(table).cpu_share, 160);
    ASSERT_EQ(table.RemoveGrouped(key), "");
    EXPECT_EQ(Query(table).cpu_share,
              0);  // copy-b has no V; never combine copies
    ASSERT_EQ(table.StoreGrouped(Shared(1, 160, 1, "v-b", "copy-b")), "");
    EXPECT_EQ(Query(table).cpu_share, 160);
    ASSERT_EQ(table.RemoveGrouped(value), "");
    EXPECT_EQ(Query(table).cpu_share, 160);
}

TEST(SpecialKV, DuplicateStoresDoNotCreateReferencesAndDomainsRestrictReaders) {
    PrefixCacheTable table;
    ASSERT_TRUE(table.Register(Registration(Layout())).error.empty());
    StoreFull(table);
    auto checkpoint = Shared(1, 160, 0, "checkpoint");
    ASSERT_EQ(table.StoreGrouped(checkpoint), "");
    ASSERT_EQ(table.StoreGrouped(checkpoint), "");
    ASSERT_EQ(table.RemoveGrouped(checkpoint), "");
    EXPECT_EQ(Query(table).cpu_share, 0);
    checkpoint.storage_domain = "unreadable-pool";
    ASSERT_EQ(table.StoreGrouped(checkpoint), "");
    EXPECT_EQ(Query(table).cpu_share, 0);
}

TEST(SpecialKV, ClearAndUnregisterRetractEveryGroupWithoutRemovingOtherRanks) {
    PrefixCacheTable table;
    const auto layout = Layout();
    ASSERT_TRUE(table.Register(Registration(layout)).error.empty());
    ASSERT_TRUE(table.Register(Registration(layout, "p0", 1)).error.empty());
    StoreFull(table);
    ASSERT_EQ(table.StoreGrouped(Engine(1, {160})), "");
    ASSERT_EQ(
        table.StoreGrouped(Engine(0, {16}, StorageTier::kDevice, "p0", 1)), "");
    ASSERT_EQ(
        table.StoreGrouped(Engine(1, {16}, StorageTier::kDevice, "p0", 1)), "");
    ASSERT_EQ(table.ClearGroupedSource(Context(), "stream-p0-0"), "");
    EXPECT_EQ(Query(table).rank_matches.at(0).device, 0);
    EXPECT_EQ(Query(table).rank_matches.at(1).device, 16);
    ASSERT_EQ(table.Unregister(Context(), "p0", 1), "");
    EXPECT_FALSE(Query(table).rank_matches.contains(1));
}

TEST(SpecialKV, LayoutConflictsAndUngroupedWritesAreRejected) {
    PrefixCacheTable table;
    auto registration = Registration(Layout());
    ASSERT_TRUE(table.Register(registration).error.empty());
    auto changed = std::make_shared<CacheLayout>(*registration.layout);
    changed->groups[1].alignment_tokens = 32;
    registration.layout = changed;
    EXPECT_FALSE(table.Register(registration).error.empty());
    EXPECT_FALSE(table
                     .StoreEngine({.context = Context(),
                                   .prefixes = {{1}},
                                   .owner = {"stream-p0-0", "p0", 0},
                                   .effective_block_size = 16})
                     .empty());
    auto invalid = Engine(0, {16});
    invalid.group = 100;
    EXPECT_FALSE(table.StoreGrouped(invalid).empty());
}

TEST(SpecialKV, GroupSpansUseProducerChainAndDoNotMultiplyCompressionRatio) {
    PrefixCacheTable table;
    ASSERT_TRUE(table
                    .Register(Registration(
                        Layout({Group("compressed", MatchPolicy::kDense, 32)})))
                    .error.empty());
    ASSERT_EQ(table.StoreGrouped(Engine(0, {32, 64, 96, 128, 160})), "");
    EXPECT_EQ(Query(table).device, 160);
    ASSERT_EQ(table.RemoveGrouped(Engine(0, {64})), "");
    EXPECT_EQ(Query(table).device, 32);
}

TEST(SpecialKV, CapacityBoundsAllPhysicalPartReferences) {
    auto group = Group("state", MatchPolicy::kCheckpoint);
    group.parts = {"k", "v"};
    auto layout = std::make_shared<CacheLayout>(*Layout({group}));
    layout->max_records = 2;
    PrefixCacheTable table;
    ASSERT_TRUE(table.Register(Registration(layout)).error.empty());
    ASSERT_EQ(table.StoreGrouped(Shared(0, 160, 0, "k")), "");
    ASSERT_EQ(table.StoreGrouped(Shared(0, 160, 1, "v")), "");
    EXPECT_EQ(Query(table).cpu_share, 160);
    ASSERT_EQ(table.StoreGrouped(Shared(0, 128, 0, "another")), "");
    EXPECT_EQ(Query(table).cpu_share, 0);
    EXPECT_LE(table.GetGlobalView().contexts.at(0).prefix_count, 1u);
}

SourceLayout Binding() {
    return {.layout = Layout(),
            .source = LayoutSource::kVllm,
            .groups = {{0, 0}, {1, 1}}};
}

common::ServiceConfig Service(PublisherKind kind = PublisherKind::kVllm) {
    return {.endpoint = "tcp://127.0.0.1:19876",
            .publisher_kind = kind,
            .model_name = "hybrid-model",
            .tenant_id = "default",
            .instance_id = "p0",
            .block_size = 16,
            .hash_profile = Profile(kind == PublisherKind::kSglang)};
}

std::vector<HashBlock> HashesFor(
    const ContextKey& context, const std::vector<int32_t>& tokens,
    const HashProfile& profile = Profile(), HashDomain domain = HashDomain::kRaw,
    std::optional<std::string> salt = std::nullopt,
    VllmExtraKeyFormat extra_format = VllmExtraKeyFormat::kUntagged) {
    std::vector<HashBlock> blocks;
    std::string error;
    auto strategy =
        CreateHashStrategy(profile, &error, domain, std::nullopt, extra_format);
    EXPECT_NE(strategy, nullptr) << error;
    if (strategy)
        EXPECT_EQ(strategy->Compute(context, tokens, salt, &blocks), "");
    return blocks;
}

TEST(DynamicDiscovery, ArbitraryModelNamesStartOrdinaryWithoutWhitelist) {
    for (const char* model : {"unknown-model", "GLM-5.2", "GLM-5.3-Flash",
                              "DeepSeek-V4.1-Flash", "Qwen/Qwen3.5-397B-A17B",
                              "my-custom-serving-alias"}) {
        SCOPED_TRACE(model);
        auto service = Service();
        service.model_name = model;
        auto registration = Registration(nullptr);
        registration.context.model_name = model;
        PrefixCacheTable table;
        ASSERT_TRUE(table.Register(registration).error.empty());
        EXPECT_FALSE(
            PrefixCacheTableTestPeer::IsHybrid(table, registration.context));
        const auto hashes =
            HashesFor(registration.context, Tokens(), service.hash_profile);
        std::vector<ProjectedPrefix> prefixes;
        for (const auto& hash : hashes) prefixes.push_back(hash.projected);
        ASSERT_EQ(table.StoreEngine({.context = registration.context,
                                     .prefixes = prefixes,
                                     .owner = {service.endpoint, "p0", 0},
                                     .effective_block_size = 16}),
                  "");
        EXPECT_EQ(table.Query(registration.context, Tokens()).at("p0").device,
                  160);
    }
}

TEST(CacheLayouts, CheckedLcmHandlesNormalAndOverflowCases) {
    EXPECT_EQ(CheckedLcm(16, 64), std::optional<int64_t>(64));
    EXPECT_EQ(CheckedLcm(32, 48), std::optional<int64_t>(96));
    EXPECT_FALSE(CheckedLcm(0, 16).has_value());
    EXPECT_FALSE(CheckedLcm(-16, 32).has_value());
    EXPECT_FALSE(CheckedLcm(kMaxAlignmentTokens, 3).has_value());
    EXPECT_FALSE(
        CheckedLcm(std::numeric_limits<int64_t>::max(), 2).has_value());
}

TEST(CacheLayouts, RejectsMalformedInternalGeometry) {
    auto layout = *Layout();
    layout.groups[1].id = "full";
    EXPECT_FALSE(ValidateCacheLayout(layout).empty());
    layout = *Layout();
    layout.groups[0].block_tokens = 17;
    EXPECT_FALSE(ValidateCacheLayout(layout).empty());
    layout = *Layout();
    layout.groups.clear();
    EXPECT_FALSE(ValidateCacheLayout(layout).empty());
    layout = *Layout();
    layout.groups[1].match = MatchPolicy::kWindow;
    EXPECT_FALSE(ValidateCacheLayout(layout).empty());
}

TEST(CacheLayouts, OrdinaryServiceDoesNotAllocateHybridState) {
    PrefixCacheTable table;
    auto registration = Registration(nullptr);
    ASSERT_TRUE(table.Register(registration).error.empty());
    ASSERT_EQ(table.StoreEngine({.context = Context(),
                                 .prefixes = {Hashes()[0].projected},
                                 .owner = {"stream", "p0", 0},
                                 .effective_block_size = 16}),
              "");
    EXPECT_EQ(Query(table).device, 16);
    const auto snapshot = PrefixCacheTableTestPeer::Snapshot(table);
    EXPECT_EQ(snapshot.contexts.at(Context()).blocks.size(), 1u);
}

TEST(SpecialKV, MatchesPinnedVllmCheckpointAndWindowDecisions) {
    const auto fixtures = test::LoadJsonFixture("special_kv_vectors.json");
    for (const auto& item : fixtures["matcher_cases"]) {
        SCOPED_TRACE(item.toStyledString());
        const bool window = item["policy"].asString() == "window";
        PrefixCacheTable table;
        ASSERT_TRUE(
            table
                .Register(Registration(Layout({Group(
                    "component",
                    window ? MatchPolicy::kWindow : MatchPolicy::kCheckpoint,
                    16, window ? 33 : 0)})))
                .error.empty());
        GroupMutation mutation{.context = Context(),
                               .group = 0,
                               .owner = EngineOwner{"stream-p0-0", "p0", 0}};
        const auto hashes = Hashes();
        for (const auto& endpoint : item["present"])
            mutation.prefixes.push_back(
                hashes.at(endpoint.asUInt() / 16 - 1).projected);
        ASSERT_EQ(table.StoreGrouped(mutation), "");
        EXPECT_EQ(table.Query(Context(), Tokens(128)).at("p0").device,
                  item["expected"].asInt64());
    }
}

TEST(SpecialKV, ExplicitL3TrailingPagesAndOptionalSidecars) {
    auto window = Group("tail", MatchPolicy::kWindow, 16, 0);
    window.trailing_blocks = 3;
    auto optional = Group("compressed-alternative", MatchPolicy::kDense);
    optional.required = false;
    PrefixCacheTable table;
    ASSERT_TRUE(
        table.Register(Registration(Layout({window, optional}))).error.empty());
    ASSERT_EQ(table.StoreGrouped(Shared(0, 128, 0, "tail-a")), "");
    ASSERT_EQ(table.StoreGrouped(Shared(0, 144, 0, "tail-b")), "");
    EXPECT_EQ(Query(table).cpu_share, 0);
    ASSERT_EQ(table.StoreGrouped(Shared(0, 160, 0, "tail-c")), "");
    EXPECT_EQ(Query(table).cpu_share, 160);
    ASSERT_EQ(table.RemoveGrouped(Shared(0, 144, 0, "tail-b")), "");
    EXPECT_EQ(Query(table).cpu_share, 0);
}

TEST(SpecialKVHashes, DistinctStorageAndEventDomainsMeetAtLogicalBoundary) {
    auto layout = std::make_shared<CacheLayout>(
        *Layout({Group("full", MatchPolicy::kDense),
                 Group("window", MatchPolicy::kWindow, 16, 33)}));
    layout->hash_domains = {HashDomain::kSglangStorage,
                            HashDomain::kSglangDynamo};
    const auto profile = Profile(true);
    auto registration = Registration(layout, "p0", 0, profile);
    registration.publisher_kind = PublisherKind::kSglang;
    PrefixCacheTable table;
    ASSERT_TRUE(table.Register(registration).error.empty());
    GroupMutation full{.context = Context(),
                       .group = 0,
                       .owner = EngineOwner{"native", "p0", 0},
                       .hash_domain = HashDomain::kSglangDynamo};
    for (const auto& hash : Hashes(profile, HashDomain::kSglangDynamo, "salt"))
        full.prefixes.push_back(hash.projected);
    ASSERT_EQ(table.StoreGrouped(full), "");
    const auto storage = Hashes(profile, HashDomain::kSglangStorage, "salt");
    GroupMutation window{
        .context = Context(),
        .prefixes = {storage[8].projected, storage[9].projected},
        .group = 1,
        .part = 0,
        .tier = StorageTier::kCpuShare,
        .owner = SharedObjectOwner{"raw", "backend", "window"},
        .storage_domain = "pool",
        .hash_domain = HashDomain::kSglangStorage};
    ASSERT_EQ(table.StoreGrouped(window), "");
    const auto matched = table.Query(Context(), Tokens(), "salt").at("p0");
    EXPECT_EQ(matched.device, 0);
    EXPECT_EQ(matched.cpu_share, 160);
    EXPECT_EQ(table.Query(Context(), Tokens(), "wrong-salt").at("p0").cpu_share,
              0);
}

std::string FromHex(const std::string& text) {
    std::string data;
    for (size_t i = 0; i < text.size(); i += 2)
        data.push_back(
            static_cast<char>(std::stoul(text.substr(i, 2), nullptr, 16)));
    return data;
}

TEST(SpecialKVEvents, DecodesUnmodifiedProducerSerializerFixtures) {
    const auto fixture = test::LoadJsonFixture("special_kv_vectors.json");
    const auto vl_bytes =
        FromHex(fixture["vllm_checkpoint_msgpack"].asString());
    const auto vl = zmq::DecodeVllmEventBatch(vl_bytes.data(), vl_bytes.size());
    ASSERT_TRUE(vl.ok) << vl.error;
    ASSERT_EQ(vl.batch.events.size(), 1u);
    ASSERT_TRUE(vl.batch.events[0].ok()) << vl.batch.events[0].error;
    const auto& checkpoint =
        std::get<zmq::VllmStoredEvent>(*vl.batch.events[0].event);
    EXPECT_EQ(checkpoint.group_idx, 1);
    EXPECT_EQ(checkpoint.kv_cache_spec_kind, "mamba");
    ASSERT_TRUE(checkpoint.token_ids);
    EXPECT_TRUE(checkpoint.token_ids->empty());
    const auto sg_bytes = FromHex(fixture["sglang_page_msgpack"].asString());
    const auto sg =
        zmq::DecodeSglangEventBatch(sg_bytes.data(), sg_bytes.size());
    ASSERT_TRUE(sg.ok) << sg.error;
    ASSERT_EQ(sg.batch.events.size(), 1u);
    ASSERT_TRUE(sg.batch.events[0].ok()) << sg.batch.events[0].error;
    const auto& page =
        std::get<zmq::SglangStoredEvent>(*sg.batch.events[0].event);
    EXPECT_EQ(page.block_hashes.at(0), std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(page.cache_salt, "tenant-A");
}

zmq::MessageMetadata Metadata(const common::ServiceConfig& service) {
    zmq::MessageMetadata metadata;
    metadata.endpoint = service.endpoint;
    metadata.publisher_kind = service.publisher_kind;
    return metadata;
}

zmq::VllmEventBatch Batch(zmq::VllmEvent event) {
    zmq::VllmEventBatch batch;
    zmq::DecodedEvent<zmq::VllmEvent> decoded;
    decoded.event = std::move(event);
    batch.events.push_back(std::move(decoded));
    return batch;
}

TEST(SpecialKVEvents, VllmCheckpointEmptyTokensAndStaleRetraction) {
    const auto service = Service();
    const auto binding = Binding();
    EventManager manager({}, 0);
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register(Registration(binding.layout))
                    .error.empty());
    KVEventHandler handler(&manager, service, binding);
    zmq::VllmStoredEvent event;
    event.block_size = 16;
    event.medium = "gpu";
    event.group_idx = 0;
    event.kv_cache_spec_kind = "full_attention";
    for (const auto& hash : Hashes())
        event.block_hashes.emplace_back(hash.projected.value);
    ASSERT_EQ(handler.HandleBatch(Batch(event), Metadata(service)), "");
    event.block_hashes = {Hashes().back().projected.value};
    event.group_idx = 1;
    event.kv_cache_spec_kind = "mamba";
    event.token_ids = std::vector<int32_t>{};
    ASSERT_EQ(handler.HandleBatch(Batch(event), Metadata(service)), "");
    EXPECT_EQ(Query(*manager.GetIndexer()).device, 160);
    handler.OnSourceStale("p0", Metadata(service), "unrecoverable gap");
    EXPECT_EQ(Query(*manager.GetIndexer()).device, 0);
}

TEST(SpecialKVEvents, PlaceholderAndUnknownGroupCannotContributeHits) {
    const auto service = Service();
    const auto binding = Binding();
    EventManager manager({}, 0);
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register(Registration(binding.layout))
                    .error.empty());
    KVEventHandler handler(&manager, service, binding);
    zmq::VllmStoredEvent event;
    event.block_size = 0;
    event.medium = "gpu";
    event.group_idx = 1;
    event.kv_cache_spec_kind = "mamba";
    event.block_hashes = {Hashes().back().projected.value};
    ASSERT_EQ(handler.HandleBatch(Batch(event), Metadata(service)), "");
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().contexts.at(0).prefix_count,
              0u);
    event.block_size = 16;
    event.group_idx = 9;
    ASSERT_EQ(handler.HandleBatch(Batch(event), Metadata(service)), "");
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().contexts.at(0).prefix_count,
              0u);
}

TEST(SpecialKVEvents, VllmLookaheadHashesAreIgnored) {
    const auto service = Service();
    const auto binding = Binding();
    EventManager manager({}, 0);
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register(Registration(binding.layout))
                    .error.empty());
    KVEventHandler handler(&manager, service, binding);
    zmq::VllmStoredEvent event;
    event.block_size = 16;
    event.medium = "gpu";
    event.group_idx = 0;
    event.kv_cache_spec_kind = "full_attention";
    event.block_hashes = {Hashes().front().projected.value};
    event.hash_lookahead_tokens = 1;
    ASSERT_EQ(handler.HandleBatch(Batch(event), Metadata(service)), "");
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().contexts.at(0).prefix_count,
              0u);
    event.hash_lookahead_tokens = 0;
    ASSERT_EQ(handler.HandleBatch(Batch(event), Metadata(service)), "");
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().contexts.at(0).prefix_count,
              1u);
}

TEST(SpecialKVEvents, NativeDenseAliasesRetainPhysicalRecoveryBoundary) {
    const auto service = Service();
    auto binding = Binding();
    binding.layout = Layout({Group("full", MatchPolicy::kDense, 32),
                             Group("state", MatchPolicy::kCheckpoint)});
    EventManager manager({}, 0);
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register(Registration(binding.layout))
                    .error.empty());
    KVEventHandler handler(&manager, service, binding);
    zmq::VllmStoredEvent event;
    event.block_size = 16;
    event.medium = "gpu";
    event.group_idx = 0;
    event.kv_cache_spec_kind = "full_attention";
    event.block_hashes = {Hashes().at(1).projected.value};
    ASSERT_EQ(handler.HandleBatch(Batch(event), Metadata(service)), "");
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().contexts.at(0).prefix_count,
              1u);
    ASSERT_EQ(manager.GetIndexer()->StoreGrouped(Engine(1, {16, 32})), "");
    EXPECT_EQ(Query(*manager.GetIndexer()).device, 32);
    EXPECT_EQ(
        manager.GetIndexer()->Query(Context(), Tokens(16)).at("p0").device, 0);
}

TEST(SpecialKVEvents, NativeSglangPagesCannotManufactureIndependentComponents) {
    auto layout = std::make_shared<CacheLayout>(*Layout());
    layout->hash_domains = {HashDomain::kSglangEvent,
                            HashDomain::kSglangStorage};
    layout->groups[1] = Group("state", MatchPolicy::kWindow, 16, 33);
    SourceLayout binding{.layout = layout,
                         .source = LayoutSource::kSglang,
                         .groups = {{0, 0}},
                         .hash_domain = HashDomain::kSglangEvent};
    auto service = Service(PublisherKind::kSglang);
    auto registration =
        Registration(binding.layout, "p0", 0, service.hash_profile);
    registration.publisher_kind = PublisherKind::kSglang;
    EventManager manager({}, 0);
    ASSERT_TRUE(manager.GetIndexer()->Register(registration).error.empty());
    KVEventHandler handler(&manager, service, binding);
    zmq::SglangStoredEvent event;
    event.block_size = 16;
    event.medium = "gpu";
    for (const auto& hash :
         Hashes(service.hash_profile, HashDomain::kSglangEvent))
        event.block_hashes.push_back(hash.projected.value);
    zmq::SglangEventBatch batch;
    batch.events.push_back({.event = event});
    ASSERT_EQ(handler.HandleBatch(batch, Metadata(service)), "");
    EXPECT_EQ(Query(*manager.GetIndexer()).disk, 0);
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().contexts.at(0).prefix_count,
              10u);
    handler.OnSourceStale("p0", Metadata(service), "unrecoverable gap");
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().contexts.at(0).prefix_count,
              0u);
}

TEST(SpecialKVEvents, ConnectorCpuAnnouncementsDoNotChangeGroupedResidency) {
    const auto binding = Binding();
    const auto service = Service();
    EventManager manager({}, 0);
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register(Registration(binding.layout))
                    .error.empty());
    StoreFull(*manager.GetIndexer());
    KVEventHandler handler(&manager, service, binding);
    zmq::VllmStoredEvent event;
    event.block_size = 16;
    event.medium = "cpu";
    event.block_hashes = {Hashes().back().projected.value};
    for (int64_t group : {0, 1}) {
        event.group_idx = group;
        ASSERT_EQ(handler.HandleBatch(Batch(event), Metadata(service)), "");
    }
    EXPECT_EQ(Query(*manager.GetIndexer()).device, 0);
    EXPECT_EQ(Query(*manager.GetIndexer()).disk, 0);
    ASSERT_EQ(manager.GetIndexer()->StoreGrouped(Engine(1, {160})), "");
    zmq::VllmRemovedEvent removed;
    removed.medium = "cpu";
    removed.group_idx = 1;
    removed.block_hashes = event.block_hashes;
    ASSERT_EQ(handler.HandleBatch(Batch(removed), Metadata(service)), "");
    EXPECT_EQ(Query(*manager.GetIndexer()).device, 160);
}

TEST(SpecialKVEvents, MooncakeMinimalRemoveRetractsOneRequiredObject) {
    auto layout = std::make_shared<CacheLayout>(*Layout());
    layout->groups[1].parts = {"k", "v"};
    SourceLayout binding{.layout = layout,
                         .source = LayoutSource::kMooncake,
                         .objects = {{"namespace/", "_k", 1, 0, "pool-copy"},
                                     {"namespace/", "_v", 1, 1, "pool-copy"}},
                         .storage_domain = "pool"};
    auto service = Service(PublisherKind::kMooncake);
    EventManager manager({}, 0);
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register(Registration(binding.layout))
                    .error.empty());
    StoreFull(*manager.GetIndexer());
    KVEventHandler handler(&manager, service, binding);
    const std::string key = "namespace/" + DigestToHex(Hashes().back().digest);
    auto send = [&](auto event) {
        zmq::MooncakeEventBatch batch;
        zmq::DecodedEvent<zmq::MooncakeEvent> decoded;
        decoded.event = std::move(event);
        batch.events.push_back(std::move(decoded));
        EXPECT_EQ(handler.HandleBatch(batch, Metadata(service)), "");
    };
    zmq::MooncakeStoredEvent stored;
    stored.fields.backend_id = "backend";
    stored.fields.tenant_id = "default";
    stored.fields.medium = "cpu";
    stored.object.object_key = key + "_k";
    send(stored);
    EXPECT_EQ(Query(*manager.GetIndexer()).cpu_share, 0);
    stored.object.object_key = key + "_v";
    send(stored);
    EXPECT_EQ(Query(*manager.GetIndexer()).cpu_share, 160);
    zmq::MooncakeRemovedEvent removed;
    removed.fields.backend_id = "backend";
    removed.fields.tenant_id = "default";
    removed.object.object_key =
        key + "_k";  // no model/group/block-size/medium assertions
    send(removed);
    EXPECT_EQ(Query(*manager.GetIndexer()).cpu_share, 0);
}

// Registration rollback may discard only a context nothing else uses: grouped
// shared entries live in the context's HybridIndex, not in its blocks.
TEST(SpecialKVDeployment, DiscardUnusedContextKeepsGroupedSharedEntries) {
    PrefixCacheTable table;
    bool created = false;
    ASSERT_EQ(table.BindLayout(Context(), Profile(), Layout(), &created), "");
    EXPECT_TRUE(created);
    created = false;
    ASSERT_EQ(table.BindLayout(Context(), Profile(), Layout(), &created), "");
    EXPECT_FALSE(created);

    ASSERT_EQ(table.StoreGrouped(Shared(1, 128, 0, "checkpoint")), "");
    table.DiscardUnusedContext(Context());
    EXPECT_EQ(table.GetGlobalView().context_count, 1);
}

// A store whose ZMQ client fails to start must not leave stale context state,
// and a retry with another hash profile succeeds cleanly (#6140).
TEST(SpecialKVDeployment, FailedStoreStartCreatesNoState) {
    EventManager manager({}, 0);
    auto store = Service(PublisherKind::kMooncake);
    store.model_name = "custom-hybrid-model";
    store.endpoint = "x";
    const auto [inserted, error] =
        kvevent::EventManagerTestPeer::Subscribe(manager, store);
    ASSERT_FALSE(inserted);
    EXPECT_NE(error.find("ZMQ client"), std::string::npos);
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 0);

    auto retry = Service(PublisherKind::kMooncake);
    retry.model_name = "custom-hybrid-model";
    common::HashProfileConfig seeded{"vllm_v1", "sha256_cbor", "1", "low64_be"};
    ASSERT_EQ(ResolveHashProfile(seeded, &retry.hash_profile), "");
    EXPECT_TRUE(kvevent::EventManagerTestPeer::Subscribe(manager, retry).first);
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 0);
}

zmq::VllmEventBatch VllmBatch(std::vector<zmq::VllmEvent> events) {
    zmq::VllmEventBatch batch;
    for (auto& event : events) {
        batch.events.push_back({.event = std::move(event)});
    }
    return batch;
}

zmq::MooncakeEventBatch MooncakeBatch(std::vector<zmq::MooncakeEvent> events) {
    zmq::MooncakeEventBatch batch;
    for (auto& event : events) {
        batch.events.push_back({.event = std::move(event)});
    }
    return batch;
}

TEST(DynamicDiscovery, ArbitraryCustomModelNamesPromoteForMambaAndSwa) {
    // 1. Custom alias with full_attention + mamba checkpoint.
    {
        auto service = Service();
        service.model_name = "my-custom-mamba-alias";
        const ContextKey ctx{"default", service.model_name, "", 16};
        EventManager manager({}, 0);
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = ctx,
                                    .profile = service.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
        KVEventHandler handler(&manager, service);
        const auto hashes = HashesFor(ctx, Tokens(), service.hash_profile);

        zmq::VllmStoredEvent dense;
        dense.block_size = 16;
        dense.medium = "GPU";
        dense.group_idx = 0;
        dense.kv_cache_spec_kind = "full_attention";
        for (const auto& h : hashes) dense.block_hashes.push_back(h.projected.value);

        zmq::VllmStoredEvent mamba;
        mamba.block_size = 16;
        mamba.medium = "GPU";
        mamba.group_idx = 1;
        mamba.kv_cache_spec_kind = "mamba";
        mamba.block_hashes = {hashes.back().projected.value};

        ASSERT_EQ(handler.HandleBatch(VllmBatch({dense, mamba}),
                                      Metadata(service)),
                  "");
        EXPECT_TRUE(
            PrefixCacheTableTestPeer::IsHybrid(*manager.GetIndexer(), ctx));
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens()).at("p0").device,
                  160);
    }

    // 2. Custom alias with compressed MLA (block 64) + sliding_window_mla
    //    (block 32, window 65 -> 2 trailing blocks) across Device & Store.
    {
        auto service = Service();
        service.model_name = "org/custom-ds-swa-alias";
        const ContextKey ctx{"default", service.model_name, "", 16};
        EventManager manager({}, 0);
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = ctx,
                                    .profile = service.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
        KVEventHandler engine(&manager, service);
        auto store_svc = Service(PublisherKind::kMooncake);
        store_svc.model_name = service.model_name;
        store_svc.endpoint = "tcp://127.0.0.1:49022";
        KVEventHandler store(&manager, store_svc);

        const auto hashes = HashesFor(ctx, Tokens(), service.hash_profile);
        zmq::VllmStoredEvent mla;
        mla.block_size = 64;
        mla.medium = "GPU";
        mla.group_idx = 0;
        mla.kv_cache_spec_kind = "mla_attention";
        mla.block_hashes = {hashes.at(3).projected.value,
                            hashes.at(7).projected.value};

        zmq::VllmStoredEvent swa;
        swa.block_size = 32;
        swa.medium = "GPU";
        swa.group_idx = 1;
        swa.kv_cache_spec_kind = "sliding_window_mla";
        swa.kv_cache_spec_sliding_window = 65;
        swa.block_hashes = {hashes.at(5).projected.value,
                            hashes.at(7).projected.value};

        ASSERT_EQ(engine.HandleBatch(VllmBatch({mla, swa}), Metadata(service)),
                  "");
        auto hit = [&] {
            return manager.GetIndexer()->Query(ctx, Tokens()).at("p0");
        };
        EXPECT_EQ(hit().device, 128);

        // Removing the first compressed MLA block breaks device continuity;
        // Mooncake Store supplies group 0 block 64 via ANY-shard key, restoring
        // 128 tokens at cpu_share.
        zmq::VllmRemovedEvent remove_mla;
        remove_mla.medium = "GPU";
        remove_mla.group_idx = 0;
        remove_mla.block_hashes = {hashes.at(3).projected.value};
        ASSERT_EQ(engine.HandleBatch(Batch(remove_mla), Metadata(service)), "");
        EXPECT_EQ(hit().device, 0);

        zmq::MooncakeStoredEvent stored;
        stored.fields.backend_id = "master";
        stored.fields.tenant_id = "default";
        stored.fields.model_name = service.model_name;
        stored.fields.block_size = 16;
        stored.fields.medium = "cpu";
        stored.object.object_key =
            service.model_name +
            "@dcp:0@head_or_tp_rank:0@pp_rank:0@group:0@cache_role:kv@"
            "cache_family:c4@" +
            DigestToHex(hashes.at(3).digest);
        ASSERT_EQ(store.HandleBatch(MooncakeBatch({stored}),
                                    Metadata(store_svc)),
                  "");
        EXPECT_EQ(hit().device, 0);
        EXPECT_EQ(hit().cpu_share, 128);
    }

    // 3. ValidateVllmGroupedStoredAssertions accepts both sliding_window and
    //    sliding_window_mla for MatchPolicy::kWindow and rejects mla_attention.
    {
        auto service = Service();
        auto layout = Layout({Group("0", MatchPolicy::kDense, 64),
                              Group("1", MatchPolicy::kWindow, 32, 65)});
        zmq::VllmStoredEvent swa;
        swa.block_size = 32;
        swa.medium = "GPU";
        swa.group_idx = 1;
        swa.kv_cache_spec_sliding_window = 65;
        for (const char* kind : {"sliding_window_mla", "sliding_window"}) {
            swa.kv_cache_spec_kind = kind;
            EXPECT_EQ(ValidateVllmGroupedStoredAssertions(
                          swa, service, *layout, layout->groups[1],
                          StorageTier::kDevice),
                      "")
                << kind;
        }
        swa.kv_cache_spec_kind = "mla_attention";
        EXPECT_FALSE(ValidateVllmGroupedStoredAssertions(
                         swa, service, *layout, layout->groups[1],
                         StorageTier::kDevice)
                         .empty());
    }
}

TEST(DynamicDiscovery,
     OrdinaryToHybridReverseMigrationPreservesEarlyBlocksAndLruOrder) {
    // Part A: Prompt #1 writes blocks 0..3 in Ordinary mode (plus explicit
    // group:0 Store object and an untagged Store object). Prompt #2 arrives
    // with group 1 mamba checkpoint, upgrading Ordinary -> Hybrid without
    // losing blocks 0..3 and discarding the untagged Store object.
    {
        auto service = Service();
        service.model_name = "migrate-blocks-model";
        const ContextKey ctx{"default", service.model_name, "", 16};
        EventManager manager({}, 0);
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = ctx,
                                    .profile = service.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
        KVEventHandler engine(&manager, service);
        auto store_svc = Service(PublisherKind::kMooncake);
        store_svc.model_name = service.model_name;
        store_svc.endpoint = "tcp://127.0.0.1:49023";
        KVEventHandler store(&manager, store_svc);

        const auto hashes = HashesFor(ctx, Tokens(64), service.hash_profile);
        ASSERT_EQ(hashes.size(), 4u);

        zmq::VllmStoredEvent g0;
        g0.block_size = 16;
        g0.medium = "GPU";
        g0.group_idx = 0;
        g0.kv_cache_spec_kind = "full_attention";
        for (const auto& h : hashes) g0.block_hashes.push_back(h.projected.value);
        ASSERT_EQ(engine.HandleBatch(Batch(g0), Metadata(service)), "");
        EXPECT_FALSE(
            PrefixCacheTableTestPeer::IsHybrid(*manager.GetIndexer(), ctx));

        // Store blocks 0..2 with explicit group:0, and block 3 with an untagged
        // compact GVA key (no group_id).
        for (size_t i = 0; i < 4; ++i) {
            zmq::MooncakeStoredEvent s;
            s.fields.backend_id = "master";
            s.fields.tenant_id = "default";
            s.fields.model_name = service.model_name;
            s.fields.block_size = 16;
            s.fields.medium = "cpu";
            if (i < 3) {
                s.object.object_key =
                    service.model_name +
                    "@dcp:0@head_or_tp_rank:0@pp_rank:0@group:0@cache_role:kv@"
                    "cache_family:default@" +
                    DigestToHex(hashes[i].digest);
            } else {
                // 3-part compact GVA key has group_id == nullopt; migration
                // must drop it so untagged objects cannot fabricate group 0.
                s.object.object_key =
                    service.model_name + "@" + DigestToHex(hashes[i].digest) +
                    "@0";
            }
            ASSERT_EQ(store.HandleBatch(MooncakeBatch({s}), Metadata(store_svc)),
                      "");
        }

        // Trigger Ordinary -> Hybrid via group 1 mamba checkpoint at block 3.
        zmq::VllmStoredEvent mamba;
        mamba.block_size = 16;
        mamba.medium = "GPU";
        mamba.group_idx = 1;
        mamba.kv_cache_spec_kind = "mamba";
        mamba.block_hashes = {hashes[3].projected.value};
        ASSERT_EQ(engine.HandleBatch(Batch(mamba), Metadata(service)), "");
        EXPECT_TRUE(
            PrefixCacheTableTestPeer::IsHybrid(*manager.GetIndexer(), ctx));
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(64)).at("p0").device,
                  64);

        // Clear GPU and write Store group:1 checkpoint at block 2 (48 tokens)
        // and block 3 (64 tokens). Explicit group:0 Store blocks 0..2 migrated,
        // while untagged block 3 was dropped, so cpu_share reaches 48 (not 64).
        ASSERT_EQ(engine.HandleBatch(Batch(zmq::VllmClearedEvent{}),
                                     Metadata(service)),
                  "");
        for (size_t idx : {size_t{2}, size_t{3}}) {
            zmq::MooncakeStoredEvent s;
            s.fields.backend_id = "master";
            s.fields.tenant_id = "default";
            s.fields.model_name = service.model_name;
            s.fields.block_size = 16;
            s.fields.medium = "cpu";
            s.object.object_key =
                service.model_name +
                "@dcp:0@head_or_tp_rank:0@pp_rank:0@group:1@cache_role:kv@"
                "cache_family:default@" +
                DigestToHex(hashes[idx].digest);
            ASSERT_EQ(store.HandleBatch(MooncakeBatch({s}), Metadata(store_svc)),
                      "");
        }
        const auto hit = manager.GetIndexer()->Query(ctx, Tokens(64)).at("p0");
        EXPECT_EQ(hit.device, 0);
        EXPECT_EQ(hit.cpu_share, 48);
    }

    // Part B: Reverse iteration of write_order preserves LRU order across
    // Ordinary -> Hybrid migration.
    {
        auto service = Service();
        service.model_name = "migrate-lru-model";
        const ContextKey ctx{"default", service.model_name, "", 16};
        EventManager manager({}, 0, 0, /*max_blocks_per_context=*/10);
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = ctx,
                                    .profile = service.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
        KVEventHandler engine(&manager, service);

        std::vector<std::vector<int32_t>> seqs;
        std::vector<uint64_t> prefixes;
        for (int i = 0; i < 11; ++i) {
            std::vector<int32_t> t(16);
            std::iota(t.begin(), t.end(), 1000 * (i + 1));
            const auto h = HashesFor(ctx, t, service.hash_profile);
            seqs.push_back(std::move(t));
            prefixes.push_back(h.front().projected.value);
        }

        // Write seq[0] (oldest) through seq[9] (newest) in Ordinary mode.
        for (int i = 0; i < 10; ++i) {
            zmq::VllmStoredEvent ev;
            ev.block_size = 16;
            ev.medium = "GPU";
            ev.group_idx = 0;
            ev.kv_cache_spec_kind = "full_attention";
            ev.block_hashes = {prefixes[i]};
            ASSERT_EQ(engine.HandleBatch(Batch(ev), Metadata(service)), "");
        }
        EXPECT_FALSE(
            PrefixCacheTableTestPeer::IsHybrid(*manager.GetIndexer(), ctx));

        // Upgrade via group 1 mamba on seq[9] (already newest).
        zmq::VllmStoredEvent mamba;
        mamba.block_size = 16;
        mamba.medium = "GPU";
        mamba.group_idx = 1;
        mamba.kv_cache_spec_kind = "mamba";
        mamba.block_hashes = {prefixes[9]};
        ASSERT_EQ(engine.HandleBatch(Batch(mamba), Metadata(service)), "");
        EXPECT_TRUE(
            PrefixCacheTableTestPeer::IsHybrid(*manager.GetIndexer(), ctx));

        // Insert 11th block (seq[10]) -> evicts oldest entries (seq[0], seq[1])
        // down to floor(0.9 * 10) = 9, keeping newer migrated entries (seq[8]).
        zmq::VllmStoredEvent extra;
        extra.block_size = 16;
        extra.medium = "GPU";
        extra.group_idx = 0;
        extra.kv_cache_spec_kind = "full_attention";
        extra.block_hashes = {prefixes[10]};
        ASSERT_EQ(engine.HandleBatch(Batch(extra), Metadata(service)), "");

        // Confirm group 1 on seq[0] (evicted) and seq[8] (retained).
        mamba.block_hashes = {prefixes[0], prefixes[8]};
        ASSERT_EQ(engine.HandleBatch(Batch(mamba), Metadata(service)), "");
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, seqs[0]).at("p0").device, 0);
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, seqs[8]).at("p0").device,
                  16);
    }
}

TEST(DynamicDiscovery,
     MidStreamMambaOnlyAndNonDenseGroupZeroStayFailClosedUntilDenseConfirmed) {
    // Case A: Mid-stream attach receives only group 1 (mamba) -> provisional
    // group 0 keeps CanServeQueries() false until group 0 dense confirms.
    {
        auto service = Service();
        service.model_name = "midstream-mamba";
        const ContextKey ctx{"default", service.model_name, "", 16};
        EventManager manager({}, 0);
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = ctx,
                                    .profile = service.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
        KVEventHandler engine(&manager, service);
        const auto hashes = HashesFor(ctx, Tokens(32), service.hash_profile);

        zmq::VllmStoredEvent mamba;
        mamba.block_size = 16;
        mamba.medium = "GPU";
        mamba.group_idx = 1;
        mamba.kv_cache_spec_kind = "mamba";
        mamba.block_hashes = {hashes[1].projected.value};
        ASSERT_EQ(engine.HandleBatch(Batch(mamba), Metadata(service)), "");
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(32)).at("p0").device,
                  0);

        zmq::VllmStoredEvent dense;
        dense.block_size = 16;
        dense.medium = "GPU";
        dense.group_idx = 0;
        dense.kv_cache_spec_kind = "full_attention";
        dense.block_hashes = {hashes[0].projected.value,
                              hashes[1].projected.value};
        ASSERT_EQ(engine.HandleBatch(Batch(dense), Metadata(service)), "");
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(32)).at("p0").device,
                  32);
    }

    // Case B: Non-dense group 0 (mamba) alone cannot serve hits until a
    // confirmed kDense group (group 1 full_attention) arrives.
    {
        auto service = Service();
        service.model_name = "non-dense-group0";
        const ContextKey ctx{"default", service.model_name, "", 16};
        EventManager manager({}, 0);
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = ctx,
                                    .profile = service.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
        KVEventHandler engine(&manager, service);
        const auto hashes = HashesFor(ctx, Tokens(32), service.hash_profile);

        zmq::VllmStoredEvent mamba0;
        mamba0.block_size = 16;
        mamba0.medium = "GPU";
        mamba0.group_idx = 0;
        mamba0.kv_cache_spec_kind = "mamba";
        mamba0.block_hashes = {hashes[1].projected.value};
        ASSERT_EQ(engine.HandleBatch(Batch(mamba0), Metadata(service)), "");
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(32)).at("p0").device,
                  0);

        zmq::VllmStoredEvent dense1;
        dense1.block_size = 16;
        dense1.medium = "GPU";
        dense1.group_idx = 1;
        dense1.kv_cache_spec_kind = "full_attention";
        dense1.block_hashes = {hashes[0].projected.value,
                               hashes[1].projected.value};
        ASSERT_EQ(engine.HandleBatch(Batch(dense1), Metadata(service)), "");
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(32)).at("p0").device,
                  32);
    }
}

TEST(DynamicDiscovery, LazySlotExtensionImmediatelyBlocksStaleHits) {
    auto service = Service();
    service.model_name = "lazy-extend-model";
    const ContextKey ctx{"default", service.model_name, "", 16};
    EventManager manager({}, 0);
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register({.context = ctx,
                                .profile = service.hash_profile,
                                .instance_id = "p0",
                                .effective_block_size = 16})
                    .error.empty());
    KVEventHandler engine(&manager, service);
    const auto hashes = HashesFor(ctx, Tokens(), service.hash_profile);

    zmq::VllmStoredEvent dense;
    dense.block_size = 16;
    dense.medium = "GPU";
    dense.group_idx = 0;
    dense.kv_cache_spec_kind = "full_attention";
    for (const auto& h : hashes) dense.block_hashes.push_back(h.projected.value);

    zmq::VllmStoredEvent mamba;
    mamba.block_size = 16;
    mamba.medium = "GPU";
    mamba.group_idx = 1;
    mamba.kv_cache_spec_kind = "mamba";
    mamba.block_hashes = {hashes.back().projected.value};

    ASSERT_EQ(engine.HandleBatch(VllmBatch({dense, mamba}), Metadata(service)),
              "");
    EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens()).at("p0").device, 160);
    const uint64_t ver_before =
        PrefixCacheTableTestPeer::LayoutVersion(*manager.GetIndexer(), ctx);

    // BlockRemoved for an unseen group_idx is a safe no-op and never adds a
    // group slot.
    zmq::VllmRemovedEvent unseen_remove;
    unseen_remove.medium = "GPU";
    unseen_remove.group_idx = 5;
    unseen_remove.block_hashes = {hashes.back().projected.value};
    ASSERT_EQ(engine.HandleBatch(Batch(unseen_remove), Metadata(service)), "");
    EXPECT_EQ(
        PrefixCacheTableTestPeer::LayoutVersion(*manager.GetIndexer(), ctx),
        ver_before);
    EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens()).at("p0").device, 160);

    // Late discovery of group 2 (sliding_window, window=33 -> 2 trailing
    // blocks) lazily extends slots in O(1) and immediately rejects old blocks
    // missing group 2.
    zmq::VllmStoredEvent swa;
    swa.block_size = 16;
    swa.medium = "GPU";
    swa.group_idx = 2;
    swa.kv_cache_spec_kind = "sliding_window";
    swa.kv_cache_spec_sliding_window = 33;
    swa.block_hashes = {hashes[0].projected.value};  // Only block 0, not tail.
    ASSERT_EQ(engine.HandleBatch(Batch(swa), Metadata(service)), "");
    EXPECT_GT(
        PrefixCacheTableTestPeer::LayoutVersion(*manager.GetIndexer(), ctx),
        ver_before);
    EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens()).at("p0").device, 0);

    // Populating group 2's trailing blocks restores the 160-token hit.
    swa.block_hashes = {hashes[8].projected.value, hashes[9].projected.value};
    ASSERT_EQ(engine.HandleBatch(Batch(swa), Metadata(service)), "");
    EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens()).at("p0").device, 160);
}

TEST(DynamicDiscovery, DenseAliasAndMonotonicSpanPromotion) {
    auto service = Service();
    service.model_name = "dense-promotion-model";
    const ContextKey ctx{"default", service.model_name, "", 16};
    EventManager manager({}, 0);
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register({.context = ctx,
                                .profile = service.hash_profile,
                                .instance_id = "p0",
                                .effective_block_size = 16})
                    .error.empty());
    KVEventHandler engine(&manager, service);
    const auto hashes = HashesFor(ctx, Tokens(128), service.hash_profile);
    ASSERT_EQ(hashes.size(), 8u);

    // Promote group 0 dense span to 32 alongside group 1 mamba checkpoint.
    zmq::VllmStoredEvent dense32;
    dense32.block_size = 32;
    dense32.medium = "GPU";
    dense32.group_idx = 0;
    dense32.kv_cache_spec_kind = "mla_attention";
    dense32.block_hashes = {hashes[1].projected.value,
                            hashes[3].projected.value};
    zmq::VllmStoredEvent mamba32;
    mamba32.block_size = 32;
    mamba32.medium = "GPU";
    mamba32.group_idx = 1;
    mamba32.kv_cache_spec_kind = "mamba";
    mamba32.block_hashes = {hashes[3].projected.value};
    ASSERT_EQ(engine.HandleBatch(VllmBatch({dense32, mamba32}),
                                 Metadata(service)),
              "");
    EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(64)).at("p0").device, 64);

    // Monotonically promote group 0 span from 32 -> 64.
    zmq::VllmStoredEvent dense64 = dense32;
    dense64.block_size = 64;
    dense64.block_hashes = {hashes[3].projected.value,
                            hashes[7].projected.value};
    mamba32.block_hashes = {hashes[7].projected.value};
    ASSERT_EQ(engine.HandleBatch(VllmBatch({dense64, mamba32}),
                                 Metadata(service)),
              "");
    EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(128)).at("p0").device,
              128);

    // Subsequent fine-grained GPU alias (block_size=16 <= 64) is accepted
    // without shrinking the physical 64-token recovery boundary.
    zmq::VllmStoredEvent alias16 = dense32;
    alias16.block_size = 16;
    alias16.block_hashes = {hashes[0].projected.value};
    ASSERT_EQ(engine.HandleBatch(Batch(alias16), Metadata(service)), "");
    EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(32)).at("p0").device, 0);
    EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(128)).at("p0").device,
              128);
}

TEST(DynamicDiscovery,
     PreScanFiltersInvalidEventsAndFailClosesConflictsAndNonAlignMamba) {
    // 1. Non-GPU, placeholder (block_size=0), negative group_idx, and LoRA
    //    mismatches never upgrade an ordinary context.
    {
        auto service = Service();
        service.model_name = "prescan-filter-model";
        const ContextKey ctx{"default", service.model_name, "", 16};
        EventManager manager({}, 0);
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = ctx,
                                    .profile = service.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
        KVEventHandler engine(&manager, service);
        const auto hashes = HashesFor(ctx, Tokens(16), service.hash_profile);

        zmq::VllmStoredEvent cpu_mamba;
        cpu_mamba.block_size = 16;
        cpu_mamba.medium = "CPU";
        cpu_mamba.group_idx = 1;
        cpu_mamba.kv_cache_spec_kind = "mamba";
        cpu_mamba.block_hashes = {hashes[0].projected.value};

        zmq::VllmStoredEvent placeholder = cpu_mamba;
        placeholder.medium = "GPU";
        placeholder.block_size = 0;

        zmq::VllmStoredEvent neg_group = cpu_mamba;
        neg_group.medium = "GPU";
        neg_group.group_idx = -1;

        zmq::VllmStoredEvent wrong_lora = cpu_mamba;
        wrong_lora.medium = "GPU";
        wrong_lora.lora_name = "other-adapter";

        ASSERT_EQ(engine.HandleBatch(
                      VllmBatch({cpu_mamba, placeholder, neg_group, wrong_lora}),
                      Metadata(service)),
                  "");
        EXPECT_FALSE(
            PrefixCacheTableTestPeer::IsHybrid(*manager.GetIndexer(), ctx));
    }

    // 2. Policy conflict on an existing group fail-closes the context while
    //    returning "" so ZMQ transport is not falsely marked stale.
    {
        auto service = Service();
        service.model_name = "policy-conflict-model";
        const ContextKey ctx{"default", service.model_name, "", 16};
        EventManager manager({}, 0);
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = ctx,
                                    .profile = service.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
        KVEventHandler engine(&manager, service);
        const auto hashes = HashesFor(ctx, Tokens(32), service.hash_profile);

        zmq::VllmStoredEvent dense;
        dense.block_size = 16;
        dense.medium = "GPU";
        dense.group_idx = 0;
        dense.kv_cache_spec_kind = "full_attention";
        dense.block_hashes = {hashes[0].projected.value,
                              hashes[1].projected.value};

        zmq::VllmStoredEvent mamba;
        mamba.block_size = 16;
        mamba.medium = "GPU";
        mamba.group_idx = 1;
        mamba.kv_cache_spec_kind = "mamba";
        mamba.block_hashes = {hashes[1].projected.value};

        ASSERT_EQ(engine.HandleBatch(VllmBatch({dense, mamba}),
                                     Metadata(service)),
                  "");
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(32)).at("p0").device,
                  32);

        // Group 1 changes policy to sliding_window -> Context Fail-Closed.
        zmq::VllmStoredEvent conflict = mamba;
        conflict.kv_cache_spec_kind = "sliding_window";
        conflict.kv_cache_spec_sliding_window = 32;
        ASSERT_EQ(engine.HandleBatch(Batch(conflict), Metadata(service)), "");
        EXPECT_FALSE(PrefixCacheTableTestPeer::UnavailableReason(
                         *manager.GetIndexer(), ctx)
                         .empty());
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(32)).at("p0").device,
                  0);
    }

    // 3. Non-align mamba_cache_mode from /metrics or
    //    require_vllm_metrics_for_mamba=true without /metrics fail-closes
    //    contexts that observe a mamba group.
    for (const bool non_align_metrics : {false, true}) {
        SCOPED_TRACE(non_align_metrics ? "non_align" : "require_metrics");
        auto service = Service();
        service.model_name = "mamba-metrics-guard";
        const ContextKey ctx{"default", service.model_name, "", 16};
        kvevent::ConductorRuntimeOptions opts;
        opts.require_vllm_metrics_for_mamba = !non_align_metrics;
        EventManager manager({}, 0, 0, kDefaultMaxBlocks, opts);
        EngineRegistration reg{.context = ctx,
                               .profile = service.hash_profile,
                               .instance_id = "p0",
                               .effective_block_size = 16};
        if (non_align_metrics) {
            reg.observed_mamba_cache_mode = "none";
            reg.any_non_align_mamba = true;
        }
        ASSERT_TRUE(manager.GetIndexer()->Register(reg).error.empty());
        KVEventHandler engine(&manager, service);
        const auto hashes = HashesFor(ctx, Tokens(16), service.hash_profile);

        zmq::VllmStoredEvent dense;
        dense.block_size = 16;
        dense.medium = "GPU";
        dense.group_idx = 0;
        dense.kv_cache_spec_kind = "full_attention";
        dense.block_hashes = {hashes[0].projected.value};

        zmq::VllmStoredEvent mamba;
        mamba.block_size = 16;
        mamba.medium = "GPU";
        mamba.group_idx = 1;
        mamba.kv_cache_spec_kind = "mamba";
        mamba.block_hashes = {hashes[0].projected.value};

        ASSERT_EQ(engine.HandleBatch(VllmBatch({dense, mamba}),
                                     Metadata(service)),
                  "");
        EXPECT_FALSE(PrefixCacheTableTestPeer::UnavailableReason(
                         *manager.GetIndexer(), ctx)
                         .empty());
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(16)).at("p0").device,
                  0);
    }
}

TEST(DynamicDiscovery,
     StoreBeforeEnginePreservesMatchingProfileAndYieldsToMismatch) {
    // 1. Matching engine registration confirms early Store context and keeps
    //    its cached blocks with zero loss.
    {
        auto engine_svc = Service();
        engine_svc.model_name = "store-first-match";
        const ContextKey ctx{"default", engine_svc.model_name, "", 16};
        auto store_svc = Service(PublisherKind::kMooncake);
        store_svc.model_name = engine_svc.model_name;
        store_svc.endpoint = "tcp://127.0.0.1:49030";
        EventManager manager({}, 0);
        KVEventHandler store(&manager, store_svc);
        const auto hashes = HashesFor(ctx, Tokens(32), engine_svc.hash_profile);

        zmq::MooncakeStoredEvent s;
        s.fields.backend_id = "master";
        s.fields.tenant_id = "default";
        s.fields.model_name = engine_svc.model_name;
        s.fields.block_size = 16;
        s.fields.medium = "cpu";
        for (const auto& h : hashes) {
            s.object.object_key = engine_svc.model_name +
                                  "@tp_rank:0@pcp0@dcp0@pp_rank:0@" +
                                  DigestToHex(h.digest);
            ASSERT_EQ(store.HandleBatch(MooncakeBatch({s}), Metadata(store_svc)),
                      "");
        }
        EXPECT_FALSE(PrefixCacheTableTestPeer::ProfileConfirmedByEngine(
            *manager.GetIndexer(), ctx));

        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = ctx,
                                    .profile = engine_svc.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
        EXPECT_TRUE(PrefixCacheTableTestPeer::ProfileConfirmedByEngine(
            *manager.GetIndexer(), ctx));
        EXPECT_EQ(
            manager.GetIndexer()->Query(ctx, Tokens(32)).at("p0").cpu_share,
            32);
    }

    // 2. Authoritative engine with a different hash profile atomically retires
    //    the unconfirmed Store context instead of being blocked by it.
    {
        auto engine_svc = Service();
        engine_svc.model_name = "store-first-mismatch";
        const ContextKey ctx{"default", engine_svc.model_name, "", 16};
        auto store_svc = Service(PublisherKind::kMooncake);
        store_svc.model_name = engine_svc.model_name;
        store_svc.endpoint = "tcp://127.0.0.1:49031";
        ASSERT_EQ(ResolveHashProfile({"vllm_v1", "sha256_cbor", "1", "low64_be"},
                                     &store_svc.hash_profile),
                  "");
        EventManager manager({}, 0);
        KVEventHandler store(&manager, store_svc);
        const auto wrong_hashes =
            HashesFor(ctx, Tokens(16), store_svc.hash_profile);

        zmq::MooncakeStoredEvent s;
        s.fields.backend_id = "master";
        s.fields.tenant_id = "default";
        s.fields.model_name = engine_svc.model_name;
        s.fields.block_size = 16;
        s.fields.medium = "cpu";
        s.object.object_key = engine_svc.model_name +
                              "@tp_rank:0@pcp0@dcp0@pp_rank:0@" +
                              DigestToHex(wrong_hashes[0].digest);
        ASSERT_EQ(store.HandleBatch(MooncakeBatch({s}), Metadata(store_svc)),
                  "");
        EXPECT_FALSE(PrefixCacheTableTestPeer::ProfileConfirmedByEngine(
            *manager.GetIndexer(), ctx));

        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = ctx,
                                    .profile = engine_svc.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
        EXPECT_TRUE(PrefixCacheTableTestPeer::ProfileConfirmedByEngine(
            *manager.GetIndexer(), ctx));
        EXPECT_EQ(
            manager.GetIndexer()->Query(ctx, Tokens(16)).at("p0").cpu_share, 0);
        // Subsequent events from the mismatched Store are rejected.
        ASSERT_EQ(store.HandleBatch(MooncakeBatch({s}), Metadata(store_svc)),
                  "");
        EXPECT_EQ(
            manager.GetIndexer()->Query(ctx, Tokens(16)).at("p0").cpu_share, 0);
    }

    // 3. Store events targeting an unregistered model (distinct from the
    //    subscription's own configured context) must NOT create orphan
    //    provisional contexts in GetGlobalView() (neither ordinary nor hybrid).
    {
        auto store_svc = Service(PublisherKind::kMooncake);
        store_svc.model_name = "configured-store-model";
        store_svc.endpoint = "tcp://127.0.0.1:49032";
        EventManager manager({}, 0);
        KVEventHandler store(&manager, store_svc);

        const ContextKey foreign_ctx{"default", "unregistered-foreign-model",
                                     "", 16};
        const auto foreign_hashes =
            HashesFor(foreign_ctx, Tokens(16), store_svc.hash_profile);
        const std::string hex = DigestToHex(foreign_hashes[0].digest);

        zmq::MooncakeStoredEvent ordinary_foreign;
        ordinary_foreign.fields.backend_id = "master";
        ordinary_foreign.fields.tenant_id = "default";
        ordinary_foreign.fields.model_name = foreign_ctx.model_name;
        ordinary_foreign.fields.block_size = 16;
        ordinary_foreign.fields.medium = "cpu";
        ordinary_foreign.object.object_key =
            foreign_ctx.model_name + "@tp_rank:0@pcp0@dcp0@pp_rank:0@" + hex;

        zmq::MooncakeStoredEvent hybrid_foreign = ordinary_foreign;
        hybrid_foreign.object.object_key =
            foreign_ctx.model_name + "@mooncake_hybrid_v1:" +
            std::string(64, 'c') + "@group:1@block:16@" + hex + "@0";

        ASSERT_EQ(store.HandleBatch(
                      MooncakeBatch({ordinary_foreign, hybrid_foreign}),
                      Metadata(store_svc)),
                  "");
        const auto view = manager.GetIndexer()->GetGlobalView();
        EXPECT_EQ(view.context_count, 0);
        EXPECT_TRUE(view.contexts.empty());
        EXPECT_EQ(kvevent::KVEventHandlerTestPeer::BindingCount(store), 0u);
    }
}

TEST(DynamicDiscovery,
     StoreProvisionalAnyShardMinimalRemoveAndMultiContextRouting) {
    EventManager manager({}, 0);
    auto engine_a = Service();
    engine_a.model_name = "org@model-a";
    auto engine_b = Service();
    engine_b.model_name = "org@model-b";
    engine_b.endpoint = "tcp://127.0.0.1:19877";
    const ContextKey ctx_a{"default", engine_a.model_name, "", 16};
    const ContextKey ctx_b{"default", engine_b.model_name, "", 16};
    for (const auto& svc : {engine_a, engine_b}) {
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = {"default", svc.model_name, "", 16},
                                    .profile = svc.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
    }
    KVEventHandler handler_a(&manager, engine_a);
    KVEventHandler handler_b(&manager, engine_b);

    auto store_svc = Service(PublisherKind::kMooncake);
    store_svc.model_name = engine_a.model_name;
    store_svc.endpoint = "tcp://127.0.0.1:49040";
    KVEventHandler store(&manager, store_svc);

    const auto hashes_a = HashesFor(ctx_a, Tokens(64), engine_a.hash_profile);
    const auto hashes_b = HashesFor(ctx_b, Tokens(64), engine_b.hash_profile);
    const std::string schema_a(64, 'a');
    const std::string schema_b(64, 'b');

    auto hybrid_key = [](const std::string& model, const std::string& schema,
                         int group, int block, const std::string& hex,
                         int rank) {
        return model + "@mooncake_hybrid_v1:" + schema +
               "@group:" + std::to_string(group) +
               "@block:" + std::to_string(block) + "@" + hex + "@" +
               std::to_string(rank);
    };

    // 1. Store arrives BEFORE GPU confirms: provisional slots stay fail-closed.
    auto send_store = [&](const std::string& model, const std::string& key) {
        zmq::MooncakeStoredEvent ev;
        ev.fields.backend_id = "master";
        ev.fields.tenant_id = "default";
        ev.fields.model_name = model;
        ev.fields.block_size = 16;
        ev.fields.medium = "cpu";
        ev.object.object_key = key;
        ASSERT_EQ(store.HandleBatch(MooncakeBatch({ev}), Metadata(store_svc)),
                  "");
    };
    for (size_t i = 0; i < hashes_a.size(); ++i) {
        send_store(engine_a.model_name,
                   hybrid_key(engine_a.model_name, schema_a, 0, 16,
                              DigestToHex(hashes_a[i].digest), 0));
    }
    // Two TP shards (@0 and @1) for group 1 checkpoint at block 3 (64 tokens).
    const std::string shard0_a = hybrid_key(
        engine_a.model_name, schema_a, 1, 16, DigestToHex(hashes_a[3].digest), 0);
    const std::string shard1_a = hybrid_key(
        engine_a.model_name, schema_a, 1, 16, DigestToHex(hashes_a[3].digest), 1);
    send_store(engine_a.model_name, shard0_a);
    send_store(engine_a.model_name, shard1_a);
    EXPECT_EQ(manager.GetIndexer()->Query(ctx_a, Tokens(64)).at("p0").cpu_share,
              0);

    // Non-"kv" cache_role ("mtp") is silently ignored without error or slots.
    send_store(engine_a.model_name,
               engine_a.model_name +
                   "@dcp:0@head_or_tp_rank:0@pp_rank:0@group:9@cache_role:mtp@"
                   "cache_family:default@" +
                   DigestToHex(hashes_a[0].digest));

    // Conflicting hybrid_schema_digest is rejected without corrupting state.
    send_store(engine_a.model_name,
               hybrid_key(engine_a.model_name, std::string(64, 'f'), 1, 16,
                          DigestToHex(hashes_a[2].digest), 0));

    // 2. GPU confirms group 0 (mla_attention) and group 1 (mamba) on an
    //    unrelated hash -> provisional Store blocks immediately become hittable
    //    without replay!
    zmq::VllmStoredEvent confirm0;
    confirm0.block_size = 16;
    confirm0.medium = "GPU";
    confirm0.group_idx = 0;
    confirm0.kv_cache_spec_kind = "mla_attention";
    confirm0.block_hashes = {uint64_t{999999}};
    zmq::VllmStoredEvent confirm1 = confirm0;
    confirm1.group_idx = 1;
    confirm1.kv_cache_spec_kind = "mamba";
    ASSERT_EQ(handler_a.HandleBatch(VllmBatch({confirm0, confirm1}),
                                    Metadata(engine_a)),
              "");
    EXPECT_EQ(manager.GetIndexer()->Query(ctx_a, Tokens(64)).at("p0").cpu_share,
              64);

    // Also populate hybrid context B under the SAME Mooncake handler.
    for (size_t i = 0; i < hashes_b.size(); ++i) {
        send_store(engine_b.model_name,
                   hybrid_key(engine_b.model_name, schema_b, 0, 16,
                              DigestToHex(hashes_b[i].digest), 0));
    }
    send_store(engine_b.model_name,
               hybrid_key(engine_b.model_name, schema_b, 1, 16,
                          DigestToHex(hashes_b[3].digest), 0));
    ASSERT_EQ(handler_b.HandleBatch(VllmBatch({confirm0, confirm1}),
                                    Metadata(engine_b)),
              "");
    EXPECT_EQ(manager.GetIndexer()->Query(ctx_b, Tokens(64)).at("p0").cpu_share,
              64);

    // 3. Minimal MooncakeRemovedEvent (no model_name, block_size, or medium)
    //    removes shard0 of context A -> ANY-shard keeps hit at 64 while shard1
    //    remains. Removing shard1 drops context A to 0 while context B stays 64!
    auto send_minimal_remove = [&](const std::string& key) {
        zmq::MooncakeRemovedEvent rem;
        rem.fields.backend_id = "master";
        rem.fields.tenant_id = "default";
        rem.object.object_key = key;
        ASSERT_EQ(store.HandleBatch(MooncakeBatch({rem}), Metadata(store_svc)),
                  "");
    };
    send_minimal_remove(shard0_a);
    EXPECT_EQ(manager.GetIndexer()->Query(ctx_a, Tokens(64)).at("p0").cpu_share,
              64);
    send_minimal_remove(shard1_a);
    EXPECT_EQ(manager.GetIndexer()->Query(ctx_a, Tokens(64)).at("p0").cpu_share,
              0);
    EXPECT_EQ(manager.GetIndexer()->Query(ctx_b, Tokens(64)).at("p0").cpu_share,
              64);

    // 4. MooncakeClearedEvent clears every touched Hybrid context cleanly.
    zmq::MooncakeClearedEvent cleared;
    cleared.fields.backend_id = "master";
    cleared.fields.tenant_id = "default";
    ASSERT_EQ(store.HandleBatch(MooncakeBatch({cleared}), Metadata(store_svc)),
              "");
    EXPECT_EQ(manager.GetIndexer()->Query(ctx_b, Tokens(64)).at("p0").cpu_share,
              0);
}

TEST(DynamicDiscovery, AnyShardCapacityDoesNotCollapseUnderHighFanout) {
    auto service = Service();
    service.model_name = "high-fanout-model";
    const ContextKey ctx{"default", service.model_name, "", 16};
    // Small logical cap (16 blocks): old max_records=max_blocks logic would
    // collapse immediately under 32 shards per block (512 records).
    EventManager manager({}, 0, 0, /*max_blocks_per_context=*/16);
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register({.context = ctx,
                                .profile = service.hash_profile,
                                .instance_id = "p0",
                                .effective_block_size = 16})
                    .error.empty());
    KVEventHandler engine(&manager, service);
    auto store_svc = Service(PublisherKind::kMooncake);
    store_svc.model_name = service.model_name;
    store_svc.endpoint = "tcp://127.0.0.1:49045";
    KVEventHandler store(&manager, store_svc);

    const auto tokens = Tokens(16 * 16);
    const auto hashes = HashesFor(ctx, tokens, service.hash_profile);
    ASSERT_EQ(hashes.size(), 16u);

    // Confirm dynamic hybrid layout (group 0 dense + group 1 mamba) on block 0.
    zmq::VllmStoredEvent g0;
    g0.block_size = 16;
    g0.medium = "GPU";
    g0.group_idx = 0;
    g0.kv_cache_spec_kind = "full_attention";
    g0.block_hashes = {hashes[0].projected.value};
    zmq::VllmStoredEvent g1 = g0;
    g1.group_idx = 1;
    g1.kv_cache_spec_kind = "mamba";
    ASSERT_EQ(engine.HandleBatch(VllmBatch({g0, g1}), Metadata(service)), "");

    // Write 16 logical blocks with 32 physical shards each (512 total records
    // across TP/layerwise fanout) into Store group 0, plus checkpoint on block
    // 15 into group 1.
    for (size_t b = 0; b < 16; ++b) {
        const std::string hex = DigestToHex(hashes[b].digest);
        for (int shard = 0; shard < 32; ++shard) {
            zmq::MooncakeStoredEvent ev;
            ev.fields.backend_id = "master";
            ev.fields.tenant_id = "default";
            ev.fields.model_name = service.model_name;
            ev.fields.block_size = 16;
            ev.fields.medium = "cpu";
            ev.object.object_key =
                service.model_name + "@dcp:0@head_or_tp_rank:" +
                std::to_string(shard % 8) +
                "@pp_rank:0@group:0@cache_role:kv@cache_family:default@"
                "layer_id:" +
                std::to_string(shard) + "@" + hex;
            ASSERT_EQ(store.HandleBatch(MooncakeBatch({ev}),
                                        Metadata(store_svc)),
                      "");
        }
    }
    zmq::MooncakeStoredEvent cp;
    cp.fields.backend_id = "master";
    cp.fields.tenant_id = "default";
    cp.fields.model_name = service.model_name;
    cp.fields.block_size = 16;
    cp.fields.medium = "cpu";
    cp.object.object_key =
        service.model_name +
        "@dcp:0@head_or_tp_rank:0@pp_rank:0@group:1@cache_role:kv@"
        "cache_family:default@" +
        DigestToHex(hashes[15].digest);
    ASSERT_EQ(store.HandleBatch(MooncakeBatch({cp}), Metadata(store_svc)), "");

    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().contexts.at(0).prefix_count,
              16u);
    EXPECT_EQ(manager.GetIndexer()->Query(ctx, tokens).at("p0").cpu_share,
              256);

    // 17th logical block triggers logical-prefix eviction down to 90% (14).
    std::vector<int32_t> extra_tokens(16, 99999);
    const auto extra_hash = HashesFor(ctx, extra_tokens, service.hash_profile);
    zmq::MooncakeStoredEvent overflow = cp;
    overflow.object.object_key =
        service.model_name +
        "@dcp:0@head_or_tp_rank:0@pp_rank:0@group:0@cache_role:kv@"
        "cache_family:default@" +
        DigestToHex(extra_hash[0].digest);
    ASSERT_EQ(store.HandleBatch(MooncakeBatch({overflow}), Metadata(store_svc)),
              "");
    EXPECT_LE(manager.GetIndexer()->GetGlobalView().contexts.at(0).prefix_count,
              15u);
}

TEST(DynamicDiscovery, MultipleMooncakePublishersFailCloseHybridContext) {
    auto engine_svc = Service();
    engine_svc.model_name = "multi-store-hybrid";
    const ContextKey ctx{"default", engine_svc.model_name, "", 16};
    EventManager manager({}, 0);
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register({.context = ctx,
                                .profile = engine_svc.hash_profile,
                                .instance_id = "p0",
                                .effective_block_size = 16})
                    .error.empty());
    KVEventHandler engine(&manager, engine_svc);

    auto store_a_svc = Service(PublisherKind::kMooncake);
    store_a_svc.model_name = engine_svc.model_name;
    store_a_svc.instance_id = "store-a";
    store_a_svc.endpoint = "tcp://127.0.0.1:49050";
    auto store_b_svc = store_a_svc;
    store_b_svc.instance_id = "store-b";
    store_b_svc.endpoint = "tcp://127.0.0.1:49051";
    KVEventHandler store_a(&manager, store_a_svc);
    KVEventHandler store_b(&manager, store_b_svc);

    const auto hashes = HashesFor(ctx, Tokens(16), engine_svc.hash_profile);
    zmq::VllmStoredEvent g0;
    g0.block_size = 16;
    g0.medium = "GPU";
    g0.group_idx = 0;
    g0.kv_cache_spec_kind = "full_attention";
    g0.block_hashes = {hashes[0].projected.value};
    zmq::VllmStoredEvent g1 = g0;
    g1.group_idx = 1;
    g1.kv_cache_spec_kind = "mamba";
    ASSERT_EQ(engine.HandleBatch(VllmBatch({g0, g1}), Metadata(engine_svc)), "");
    EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens(16)).at("p0").device, 16);

    auto make_store = [&](const std::string& backend, int group) {
        zmq::MooncakeStoredEvent ev;
        ev.fields.backend_id = backend;
        ev.fields.tenant_id = "default";
        ev.fields.model_name = engine_svc.model_name;
        ev.fields.block_size = 16;
        ev.fields.medium = "cpu";
        ev.object.object_key =
            engine_svc.model_name +
            "@dcp:0@head_or_tp_rank:0@pp_rank:0@group:" + std::to_string(group) +
            "@cache_role:kv@cache_family:default@" +
            DigestToHex(hashes[0].digest);
        return ev;
    };
    ASSERT_EQ(store_a.HandleBatch(
                  MooncakeBatch({make_store("be-a", 0), make_store("be-a", 1)}),
                  Metadata(store_a_svc)),
              "");
    EXPECT_TRUE(PrefixCacheTableTestPeer::UnavailableReason(
                    *manager.GetIndexer(), ctx)
                    .empty());

    // Second distinct Mooncake publisher touching the Hybrid context triggers
    // Context Fail-Closed via ContextState::mooncake_streams.
    ASSERT_EQ(store_b.HandleBatch(MooncakeBatch({make_store("be-b", 0)}),
                                  Metadata(store_b_svc)),
              "");
    EXPECT_FALSE(PrefixCacheTableTestPeer::UnavailableReason(
                     *manager.GetIndexer(), ctx)
                     .empty());
    const auto hit = manager.GetIndexer()->Query(ctx, Tokens(16)).at("p0");
    EXPECT_EQ(hit.device, 0);
    EXPECT_EQ(hit.cpu_share, 0);
}

TEST(DynamicDiscovery, LateRegisteredAndIdlePeersSeeDynamicSharedHits) {
    EventManager manager({}, 0);
    PrefixCacheTable* index = manager.GetIndexer();
    auto p0 = Service();
    p0.model_name = "peer-visibility-model";
    const ContextKey ctx{"default", p0.model_name, "", 16};

    // p0 and idle peer p1 register BEFORE dynamic Hybrid upgrade (layout=null).
    for (const char* inst : {"p0", "p1"}) {
        ASSERT_TRUE(index
                        ->Register({.context = ctx,
                                    .profile = p0.hash_profile,
                                    .instance_id = inst,
                                    .effective_block_size = 16})
                        .error.empty());
    }
    KVEventHandler engine_p0(&manager, p0);
    auto store_svc = Service(PublisherKind::kMooncake);
    store_svc.model_name = p0.model_name;
    store_svc.endpoint = "tcp://127.0.0.1:49060";
    KVEventHandler store(&manager, store_svc);

    const auto hashes = HashesFor(ctx, Tokens(32), p0.hash_profile);
    zmq::VllmStoredEvent g0;
    g0.block_size = 16;
    g0.medium = "GPU";
    g0.group_idx = 0;
    g0.kv_cache_spec_kind = "full_attention";
    g0.block_hashes = {hashes[0].projected.value, hashes[1].projected.value};
    zmq::VllmStoredEvent g1;
    g1.block_size = 16;
    g1.medium = "GPU";
    g1.group_idx = 1;
    g1.kv_cache_spec_kind = "mamba";
    g1.block_hashes = {hashes[1].projected.value};
    ASSERT_EQ(engine_p0.HandleBatch(VllmBatch({g0, g1}), Metadata(p0)), "");

    auto make_store = [&](int group, size_t idx) {
        zmq::MooncakeStoredEvent ev;
        ev.fields.backend_id = "master";
        ev.fields.tenant_id = "default";
        ev.fields.model_name = p0.model_name;
        ev.fields.block_size = 16;
        ev.fields.medium = "cpu";
        ev.object.object_key =
            p0.model_name +
            "@dcp:0@head_or_tp_rank:0@pp_rank:0@group:" + std::to_string(group) +
            "@cache_role:kv@cache_family:default@" +
            DigestToHex(hashes[idx].digest);
        return ev;
    };
    ASSERT_EQ(store.HandleBatch(
                  MooncakeBatch({make_store(0, 0), make_store(0, 1),
                                 make_store(1, 1)}),
                  Metadata(store_svc)),
              "");

    // Late peer p2 registers with layout=nullptr AFTER Hybrid upgrade
    // (wildcard MatchesLayout compatibility + default_readable_domains).
    ASSERT_TRUE(index
                    ->Register({.context = ctx,
                                .profile = p0.hash_profile,
                                .instance_id = "p2",
                                .effective_block_size = 16})
                    .error.empty());

    const auto hits = index->Query(ctx, Tokens(32));
    ASSERT_EQ(hits.size(), 3u);
    EXPECT_EQ(hits.at("p0").device, 32);
    EXPECT_EQ(hits.at("p0").cpu_share, 32);
    // Idle peer p1 and late-registered peer p2 both immediately see cpu_share!
    EXPECT_EQ(hits.at("p1").device, 0);
    EXPECT_EQ(hits.at("p1").cpu_share, 32);
    EXPECT_EQ(hits.at("p2").device, 0);
    EXPECT_EQ(hits.at("p2").cpu_share, 32);
}

TEST(DynamicDiscovery, ConcurrentQueryUpgradeLazyExtensionAndCacheSalt) {
    const std::string salt = "concurrent-upgrade-salt";
    const auto tokens = Tokens(64);

    for (int round = 0; round < 16; ++round) {
        EventManager manager({}, 0);
        PrefixCacheTable* index = manager.GetIndexer();
        auto p0 = Service();
        p0.model_name = "concurrent-upgrade-model";
        const ContextKey ctx{"default", p0.model_name, "", 16};
        ASSERT_TRUE(index
                        ->Register({.context = ctx,
                                    .profile = p0.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16})
                        .error.empty());
        KVEventHandler engine(&manager, p0);

        const auto salted_hashes = HashesFor(
            ctx, tokens, p0.hash_profile, HashDomain::kRaw, salt,
            VllmExtraKeyFormat::kUntagged);
        ASSERT_EQ(salted_hashes.size(), 4u);

        zmq::VllmStoredEvent g0;
        g0.block_size = 16;
        g0.medium = "GPU";
        g0.group_idx = 0;
        g0.kv_cache_spec_kind = "full_attention";
        for (const auto& h : salted_hashes)
            g0.block_hashes.push_back(h.projected.value);
        ASSERT_EQ(engine.HandleBatch(Batch(g0), Metadata(p0)), "");
        ASSERT_EQ(index->Query(ctx, tokens, salt).at("p0").device, 64);

        std::barrier gate(3);
        std::atomic<bool> writer_done{false};
        std::jthread writer([&] {
            struct Guard {
                std::atomic<bool>& flag;
                ~Guard() { flag.store(true, std::memory_order_release); }
            } done_guard{writer_done};
            gate.arrive_and_wait();

            // 1. Ordinary -> Hybrid upgrade with group 1 mamba checkpoint.
            zmq::VllmStoredEvent g1;
            g1.block_size = 16;
            g1.medium = "GPU";
            g1.group_idx = 1;
            g1.kv_cache_spec_kind = "mamba";
            g1.block_hashes = {salted_hashes[3].projected.value};
            EXPECT_EQ(engine.HandleBatch(Batch(g1), Metadata(p0)), "");

            // 2. Late peer registration with layout=nullptr.
            EXPECT_TRUE(index
                            ->Register({.context = ctx,
                                        .profile = p0.hash_profile,
                                        .instance_id = "p1",
                                        .effective_block_size = 16})
                            .error.empty());

            // 3. Lazy slot extension adding group 2 sliding_window (window=33).
            zmq::VllmStoredEvent g2;
            g2.block_size = 16;
            g2.medium = "GPU";
            g2.group_idx = 2;
            g2.kv_cache_spec_kind = "sliding_window";
            g2.kv_cache_spec_sliding_window = 33;
            g2.block_hashes = {salted_hashes[2].projected.value,
                               salted_hashes[3].projected.value};
            EXPECT_EQ(engine.HandleBatch(Batch(g2), Metadata(p0)), "");
        });

        auto reader_fn = [&] {
            gate.arrive_and_wait();
            do {
                const auto good = index->Query(ctx, tokens, salt);
                ASSERT_TRUE(good.contains("p0"));
                const int64_t dev = good.at("p0").device;
                EXPECT_TRUE(dev == 0 || dev == 64);

                // Wrong salt must never match (guards against moved-from salt).
                const auto wrong = index->Query(ctx, tokens, "wrong-salt");
                ASSERT_TRUE(wrong.contains("p0"));
                EXPECT_EQ(wrong.at("p0").device, 0);
            } while (!writer_done.load(std::memory_order_acquire));
        };
        std::jthread reader1(reader_fn);
        std::jthread reader2(reader_fn);
        writer.join();
        reader1.join();
        reader2.join();

        const auto final_res = index->Query(ctx, tokens, salt);
        ASSERT_TRUE(final_res.contains("p0"));
        ASSERT_TRUE(final_res.contains("p1"));
        EXPECT_EQ(final_res.at("p0").device, 64);
        EXPECT_EQ(final_res.at("p1").device, 0);
        EXPECT_EQ(index->Query(ctx, tokens, "wrong-salt").at("p0").device, 0);
    }
}

TEST(DynamicDiscovery, SglangServerInfoMockHttpL3OnlyAndRuntimeSuffixGuard) {
    // 1. Mock SGLang HTTP /server_info returns verified multi-pool L3 layout
    //    with "" and "_0_swa" suffixes and supernode_domain="sn-1".
    {
        coro_http::coro_http_server server(1, 0, std::string{"127.0.0.1"});
        server.set_http_handler<coro_http::GET>(
            "/server_info", [](coro_http::coro_http_request&,
                               coro_http::coro_http_response& resp) {
                resp.set_status_and_content(
                    coro_http::status_type::ok,
                    R"({
                        "version": "0.5.22",
                        "page_size": 16,
                        "supernode_domain": "sn-1",
                        "hicache_object_layout": {
                            "enabled": true,
                            "backend": "mooncake",
                            "page_size": 16,
                            "hicache_object_layout": {
                                "key_prefix": "sg_ns_",
                                "pools": [
                                    {"pool": "kv", "suffixes": [""], "hit_policy": "all_pages"},
                                    {"pool": "swa", "suffixes": ["_0_swa"], "hit_policy": "trailing_pages", "trailing_pages": 2}
                                ]
                            }
                        }
                    })");
            });
        auto server_future = server.async_start();
        ASSERT_NE(server.port(), 0);
        const std::string origin =
            "http://127.0.0.1:" + std::to_string(server.port());

        auto engine_svc = Service(PublisherKind::kSglang);
        engine_svc.model_name = "sglang-custom-swa";
        engine_svc.endpoint = "tcp://127.0.0.1:49070";
        const ContextKey ctx{"default", engine_svc.model_name, "", 16};
        const std::vector<kvevent::StaticServiceConfig> static_cfgs{
            {engine_svc, origin}};
        const auto probes = kvevent::ProbeEngines(static_cfgs);
        ASSERT_EQ(probes.size(), 1u);

        EventManager manager({engine_svc}, 0, 0);
        manager.Start(probes);
        EXPECT_TRUE(
            PrefixCacheTableTestPeer::IsHybrid(*manager.GetIndexer(), ctx));

        const std::string eng_key =
            kvevent::MakeServiceKey(engine_svc.instance_id, "default", 0);
        auto eng_handler =
            kvevent::EventManagerTestPeer::HandlerFor(manager, eng_key);
        ASSERT_NE(eng_handler, nullptr);

        // Native SGLang L1/L2 GPU events are no-ops in L3-only hybrid mode.
        const auto storage_hashes = HashesFor(
            ctx, Tokens(), engine_svc.hash_profile, HashDomain::kSglangStorage);
        ASSERT_EQ(storage_hashes.size(), 10u);
        zmq::SglangStoredEvent l1;
        l1.block_size = 16;
        l1.medium = "GPU";
        for (const auto& h : storage_hashes) l1.block_hashes.push_back(h.projected.value);
        zmq::SglangEventBatch sg_batch;
        sg_batch.events.push_back({.event = l1});
        ASSERT_EQ(eng_handler->HandleBatch(sg_batch, Metadata(engine_svc)), "");
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens()).at("p0").device,
                  0);

        // Mooncake Store writes "" suffix ("sg_ns_<hash>") for kv and "_0_swa"
        // suffix ("sg_ns_<hash>_0_swa") for swa without any ends_with clash.
        auto store_svc = Service(PublisherKind::kMooncake);
        store_svc.model_name = engine_svc.model_name;
        store_svc.hash_profile = engine_svc.hash_profile;
        store_svc.endpoint = "tcp://127.0.0.1:49071";
        KVEventHandler store(&manager, store_svc);

        auto send_sg_store = [&](const std::string& key) {
            zmq::MooncakeStoredEvent ev;
            ev.fields.backend_id = "master";
            ev.fields.tenant_id = "default";
            ev.fields.model_name = engine_svc.model_name;
            ev.fields.block_size = 16;
            ev.fields.medium = "cpu";
            ev.object.object_key = key;
            ASSERT_EQ(
                store.HandleBatch(MooncakeBatch({ev}), Metadata(store_svc)),
                "");
        };
        for (const auto& h : storage_hashes) {
            send_sg_store("sg_ns_" + DigestToHex(h.digest));
        }
        // Only 1 trailing SWA page -> still 0; 2nd trailing page -> 160!
        send_sg_store("sg_ns_" + DigestToHex(storage_hashes[9].digest) +
                      "_0_swa");
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens()).at("p0").cpu_share,
                  0);
        const std::string swa_tail8 =
            "sg_ns_" + DigestToHex(storage_hashes[8].digest) + "_0_swa";
        send_sg_store(swa_tail8);
        const auto hit = manager.GetIndexer()->Query(ctx, Tokens()).at("p0");
        EXPECT_EQ(hit.device, 0);
        EXPECT_EQ(hit.cpu_local, 0);
        EXPECT_EQ(hit.cpu_share, 160);

        // Minimal MooncakeRemovedEvent (no model_name/block_size/medium)
        // retracts swa_tail8 cleanly.
        zmq::MooncakeRemovedEvent rem;
        rem.fields.backend_id = "master";
        rem.fields.tenant_id = "default";
        rem.object.object_key = swa_tail8;
        ASSERT_EQ(store.HandleBatch(MooncakeBatch({rem}), Metadata(store_svc)),
                  "");
        EXPECT_EQ(manager.GetIndexer()->Query(ctx, Tokens()).at("p0").cpu_share,
                  0);
        manager.Stop();
    }

    // 2. Runtime SGLang L3 suffix guard on an ordinary context without
    //    /server_info: ordinary _0_k / __k / _0_0_mla stay healthy, while
    //    _0_swa immediately fail-closes the context and purges pool_bindings_.
    {
        EventManager manager({}, 0);
        auto engine_svc = Service(PublisherKind::kSglang);
        engine_svc.model_name = "sglang-suffix-guard";
        const ContextKey ctx{"default", engine_svc.model_name, "", 16};
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register({.context = ctx,
                                    .profile = engine_svc.hash_profile,
                                    .instance_id = "p0",
                                    .effective_block_size = 16,
                                    .publisher_kind = PublisherKind::kSglang})
                        .error.empty());
        auto store_svc = Service(PublisherKind::kMooncake);
        store_svc.model_name = engine_svc.model_name;
        store_svc.hash_profile = engine_svc.hash_profile;
        store_svc.endpoint = "tcp://127.0.0.1:49075";
        KVEventHandler store(&manager, store_svc);

        const auto hashes = HashesFor(ctx, Tokens(16), engine_svc.hash_profile);
        const std::string hex = DigestToHex(hashes[0].digest);
        auto send_key = [&](const std::string& key) {
            zmq::MooncakeStoredEvent ev;
            ev.fields.backend_id = "master";
            ev.fields.tenant_id = "default";
            ev.fields.model_name = engine_svc.model_name;
            ev.fields.block_size = 16;
            ev.fields.medium = "cpu";
            ev.object.object_key = key;
            ASSERT_EQ(
                store.HandleBatch(MooncakeBatch({ev}), Metadata(store_svc)),
                "");
        };

        for (const char* ok_suffix : {"_0_k", "__k", "_0_0_mla"}) {
            send_key("ns_" + hex + ok_suffix);
        }
        EXPECT_FALSE(
            PrefixCacheTableTestPeer::IsHybrid(*manager.GetIndexer(), ctx));
        EXPECT_EQ(
            manager.GetIndexer()->Query(ctx, Tokens(16)).at("p0").cpu_share,
            16);
        EXPECT_EQ(kvevent::KVEventHandlerTestPeer::BindingCount(store), 1u);

        // Non-ordinary hybrid suffix fail-closes immediately and clears stale
        // ordinary blocks & pool_bindings_.
        send_key("ns_" + hex + "_0_swa");
        EXPECT_TRUE(
            PrefixCacheTableTestPeer::IsHybrid(*manager.GetIndexer(), ctx));
        EXPECT_FALSE(PrefixCacheTableTestPeer::UnavailableReason(
                         *manager.GetIndexer(), ctx)
                         .empty());
        EXPECT_EQ(kvevent::KVEventHandlerTestPeer::BindingCount(store), 0u);
        EXPECT_EQ(
            manager.GetIndexer()->Query(ctx, Tokens(16)).at("p0").cpu_share, 0);
    }
}

TEST(SpecialKV, MultiInstanceHybridQueryMatchesFilteredSingleInstanceQueries) {
    // Verify the single-pass multi-candidate HybridIndex::Query path produces
    // identical per-instance, per-rank, and per-tier results to querying each
    // instance individually across dense, window, and checkpoint groups plus
    // mixed engine and shared-domain replicas.
    auto g0 = Group("full", MatchPolicy::kDense, 16);
    g0.parts = {"k", "v"};
    auto g1 = Group("win", MatchPolicy::kWindow, 16, 32);
    g1.parts = {"w"};
    auto g2 = Group("state", MatchPolicy::kCheckpoint, 16);
    g2.parts = {"s"};
    auto layout = Layout({g0, g1, g2});

    PrefixCacheTable table;
    const auto hashes = Hashes();
    ASSERT_EQ(hashes.size(), 10u);

    constexpr int kInstances = 10;
    constexpr int kRanks = 3;
    for (int inst = 0; inst < kInstances; ++inst) {
        const std::string id = "p" + std::to_string(inst);
        for (int rank = 0; rank < kRanks; ++rank) {
            auto reg = Registration(layout, id, rank);
            reg.readable_domains = (inst % 2 == 0)
                                       ? std::set<std::string>{"pool-a"}
                                       : std::set<std::string>{"pool-b"};
            ASSERT_TRUE(table.Register(reg).error.empty());
        }
    }

    // Store varied engine prefixes across dense/window/checkpoint groups.
    for (int inst = 0; inst < kInstances; ++inst) {
        const std::string id = "p" + std::to_string(inst);
        for (int rank = 0; rank < kRanks; ++rank) {
            const size_t depth = 1 + ((inst * 3 + rank * 2) % 8);
            std::vector<ProjectedPrefix> pref;
            for (size_t i = 0; i < depth; ++i)
                pref.push_back(hashes[i].projected);
            const auto tier =
                (rank == 0) ? StorageTier::kDevice : StorageTier::kCpuLocal;
            for (size_t g : {size_t{0}, size_t{1}}) {
                GroupMutation gm{
                    .context = Context(),
                    .prefixes = pref,
                    .group = g,
                    .part = std::nullopt,
                    .tier = tier,
                    .owner = EngineOwner{"s-" + id + "-" + std::to_string(rank),
                                         id, rank},
                    .storage_domain = ""};
                ASSERT_EQ(table.StoreGrouped(gm), "");
            }
            if (depth >= 2) {
                GroupMutation cp{
                    .context = Context(),
                    .prefixes = {hashes[depth - 1].projected},
                    .group = 2,
                    .part = std::nullopt,
                    .tier = tier,
                    .owner = EngineOwner{"s-" + id + "-" + std::to_string(rank),
                                         id, rank},
                    .storage_domain = ""};
                ASSERT_EQ(table.StoreGrouped(cp), "");
            }
        }
    }

    // Add shared multi-part replicas in pool-a extending prefix through
    // block 7.
    for (size_t i = 0; i < 8; ++i) {
        for (size_t part = 0; part < 2; ++part) {
            GroupMutation gm{
                .context = Context(),
                .prefixes = {hashes[i].projected},
                .group = 0,
                .part = part,
                .tier = StorageTier::kCpuShare,
                .owner = SharedObjectOwner{"store", "be",
                                           "obj-0-" + std::to_string(part)},
                .storage_domain = "pool-a"};
            ASSERT_EQ(table.StoreGrouped(gm), "");
        }
        GroupMutation gm1{.context = Context(),
                          .prefixes = {hashes[i].projected},
                          .group = 1,
                          .part = size_t{0},
                          .tier = StorageTier::kCpuShare,
                          .owner = SharedObjectOwner{"store", "be", "obj-1"},
                          .storage_domain = "pool-a"};
        ASSERT_EQ(table.StoreGrouped(gm1), "");
    }
    GroupMutation cp_shared{.context = Context(),
                            .prefixes = {hashes[7].projected},
                            .group = 2,
                            .part = size_t{0},
                            .tier = StorageTier::kDisk,
                            .owner = SharedObjectOwner{"store", "be", "obj-2"},
                            .storage_domain = "pool-a"};
    ASSERT_EQ(table.StoreGrouped(cp_shared), "");

    const auto all_hits = table.Query(Context(), Tokens());
    ASSERT_EQ(all_hits.size(), static_cast<size_t>(kInstances));
    for (int inst = 0; inst < kInstances; ++inst) {
        const std::string id = "p" + std::to_string(inst);
        const auto single = table.Query(Context(), Tokens(), std::nullopt, id);
        ASSERT_EQ(single.size(), 1u);
        EXPECT_EQ(all_hits.at(id), single.at(id)) << "instance=" << id;
        // pool-a readers reach the shared disk checkpoint at 8 * 16 = 128.
        if (inst % 2 == 0) {
            EXPECT_EQ(all_hits.at(id).disk, 128) << "instance=" << id;
        }
    }
}

TEST(SpecialKV, ConcurrentTaggedRegistrationNeverProducesCrossFormatSaltedHit) {
    auto layout = Layout({Group("full", MatchPolicy::kDense, 16)});
    const ContextKey context = Context();
    const std::string salt = "hybrid-salt-race";
    const auto tokens = Tokens(512);

    std::string err;
    auto untagged_strategy =
        CreateHashStrategy(Profile(), &err, HashDomain::kRaw, std::nullopt,
                           VllmExtraKeyFormat::kUntagged);
    ASSERT_NE(untagged_strategy, nullptr) << err;
    std::vector<HashBlock> untagged_blocks;
    ASSERT_EQ(
        untagged_strategy->Compute(context, tokens, salt, &untagged_blocks),
        "");

    auto tagged_strategy =
        CreateHashStrategy(Profile(), &err, HashDomain::kRaw, std::nullopt,
                           VllmExtraKeyFormat::kTagged);
    ASSERT_NE(tagged_strategy, nullptr) << err;
    std::vector<HashBlock> tagged_blocks;
    ASSERT_EQ(tagged_strategy->Compute(context, tokens, salt, &tagged_blocks),
              "");
    ASSERT_NE(untagged_blocks[0].projected, tagged_blocks[0].projected);

    for (int round = 0; round < 32; ++round) {
        PrefixCacheTable table;
        auto old_reg = Registration(layout, "old", 0);
        old_reg.extra_key_format = std::nullopt;
        ASSERT_TRUE(table.Register(old_reg).error.empty());
        GroupMutation shared_untagged{
            .context = context,
            .prefixes = {untagged_blocks[0].projected},
            .group = 0,
            .part = size_t{0},
            .tier = StorageTier::kCpuShare,
            .owner = SharedObjectOwner{"store", "be", "obj-untagged"},
            .storage_domain = "pool"};
        ASSERT_EQ(table.StoreGrouped(shared_untagged), "");

        std::barrier gate(2);
        std::atomic<bool> done{false};
        struct ScopeDone {
            std::atomic<bool>& flag;
            ~ScopeDone() { flag.store(true, std::memory_order_release); }
        };
        std::jthread registrar([&] {
            ScopeDone signal_done{done};
            gate.arrive_and_wait();
            auto new_reg = Registration(layout, "new-tagged", 0);
            new_reg.extra_key_format = VllmExtraKeyFormat::kTagged;
            ASSERT_TRUE(table.Register(new_reg).error.empty());
            GroupMutation engine_tagged{
                .context = context,
                .prefixes = {tagged_blocks[0].projected,
                             tagged_blocks[1].projected},
                .group = 0,
                .part = std::nullopt,
                .tier = StorageTier::kDevice,
                .owner = EngineOwner{"s-new-tagged-0", "new-tagged", 0},
                .storage_domain = ""};
            ASSERT_EQ(table.StoreGrouped(engine_tagged), "");
        });

        gate.arrive_and_wait();
        do {
            const auto res = table.Query(context, tokens, salt);
            ASSERT_TRUE(res.contains("old"));
            if (!res.contains("new-tagged")) {
                EXPECT_EQ(res.at("old").cpu_share, 16);
            } else {
                EXPECT_EQ(res.at("old").disk, 0);
                const auto& hit = res.at("new-tagged");
                EXPECT_TRUE(hit.device == 0 || hit.device == 32);
                EXPECT_EQ(hit.cpu_share, hit.device);
                EXPECT_EQ(hit.disk, hit.device);
            }
        } while (!done.load(std::memory_order_acquire));
        registrar.join();

        const auto final_res = table.Query(context, tokens, salt);
        ASSERT_TRUE(final_res.contains("new-tagged"));
        EXPECT_EQ(final_res.at("old").disk, 0);
        EXPECT_EQ(final_res.at("new-tagged").device, 32);
    }
}

}  // namespace
}  // namespace mooncake::conductor
