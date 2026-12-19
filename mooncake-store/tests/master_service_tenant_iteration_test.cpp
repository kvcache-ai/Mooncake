// The tenant iteration primitives: VisitNamespaces names the namespaces that
// hold objects, a cursor of a namespace's route walks one tenant's objects,
// and the removes are built on both.

#include "master_service_test_fixture.h"

#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <map>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "common/prefix_matcher.h"
#include "random.h"
#include "tenant/quota_policy_store.h"

namespace mooncake::test {
namespace {

const TenantId kTenantA("tenant-a");
const TenantId kTenantB("tenant-b");
const TenantId kTenantC("tenant-c");

ReplicateConfig OneMemoryReplica() {
    ReplicateConfig config;
    config.replica_num = 1;
    return config;
}

class TenantIterationTest : public MasterServiceTest {
   protected:
    void TearDown() override {
        std::filesystem::remove(policy_path_);
        MasterServiceTest::TearDown();
    }

    // A multi-tenant service on which tenants A, B and C may write.
    MasterServiceConfig MultiTenantConfig() {
        TenantQuotaPolicySnapshot snapshot;
        for (const TenantId& tenant_id : {kTenantA, kTenantB, kTenantC}) {
            snapshot.tenant_quotas.emplace(tenant_id.value(), 1ULL << 30);
        }
        policy_path_ = std::filesystem::temp_directory_path() /
                       ("mooncake_tenant_iteration_test_" +
                        std::to_string(::getpid()) + ".yaml");
        std::ofstream(policy_path_) << FormatTenantQuotaPolicyYaml(snapshot);
        return MasterServiceConfig::builder()
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(policy_path_.string())
            .build();
    }

    void PutKeys(MasterService& service, const UUID& client_id,
                 const TenantId& tenant_id, const std::string& prefix,
                 int count) {
        for (int i = 0; i < count; ++i) {
            PutCompletedObject(service, client_id, prefix + std::to_string(i),
                               tenant_id, OneMemoryReplica());
        }
    }

    // The tenant's namespace; null when it was never written to.
    static const metadata::Namespace* NamespaceOf(MasterService& service,
                                                  const TenantId& tenant_id) {
        return MasterServiceTestPeer::Namespaces(service).Lookup(tenant_id);
    }

    std::set<std::string> KeysOf(MasterService& service,
                                 const TenantId& tenant_id) {
        std::set<std::string> keys;
        const metadata::Namespace* ns = NamespaceOf(service, tenant_id);
        if (ns == nullptr) {
            return keys;
        }
        for (auto object : ns->objects.ReadCursor()) {
            EXPECT_TRUE(keys.insert(object.key()).second)
                << "visited twice: " << object.key();
        }
        return keys;
    }

    std::vector<std::string> InFlightKeysOf(MasterService& service,
                                            const TenantId& tenant_id) {
        const metadata::Namespace* ns = NamespaceOf(service, tenant_id);
        return ns == nullptr ? std::vector<std::string>{} : ns->InFlightKeys();
    }

    std::filesystem::path policy_path_;
};

}  // namespace

TEST_F(TenantIterationTest, VisitNamespacesNamesTenantsHoldingObjects) {
    MasterService service(MultiTenantConfig());
    const auto context = PrepareSimpleSegment(service);
    PutKeys(service, context.client_id, kTenantA, "a", 3);
    PutKeys(service, context.client_id, kTenantB, "b", 3);
    // Tenant C held an object once and holds none now.
    PutKeys(service, context.client_id, kTenantC, "c", 1);
    ASSERT_TRUE(service.Remove("c0", kTenantC).has_value());

    std::vector<TenantId> visited;
    MasterServiceTestPeer(service).VisitNamespaces(
        [&](const TenantId& tenant_id, metadata::Namespace&) {
            visited.push_back(tenant_id);
            // No lock is held: a write to the tenant's own keys goes through.
            EXPECT_EQ(service.RemoveAll(tenant_id, /*force=*/true), 3);
        });

    EXPECT_EQ(std::set<TenantId>(visited.begin(), visited.end()),
              (std::set<TenantId>{kTenantA, kTenantB}));
    EXPECT_EQ(visited.size(), 2u);
}

TEST_F(TenantIterationTest, ReadCursorVisitsEachObjectOfItsTenantOnce) {
    MasterService service(MultiTenantConfig());
    const auto context = PrepareSimpleSegment(service);
    PutKeys(service, context.client_id, kTenantA, "a", 64);
    PutKeys(service, context.client_id, kTenantB, "b", 8);

    std::set<std::string> expected;
    for (int i = 0; i < 64; ++i) {
        expected.insert("a" + std::to_string(i));
    }
    EXPECT_EQ(KeysOf(service, kTenantA), expected);
    EXPECT_EQ(KeysOf(service, kTenantB).size(), 8u);
    EXPECT_TRUE(KeysOf(service, kTenantC).empty());

    // A ref taken by the walk names the publication it saw.
    const metadata::Namespace* ns_a = NamespaceOf(service, kTenantA);
    for (auto object : ns_a->objects.ReadCursor()) {
        const auto view = ns_a->View(object);
        EXPECT_EQ(object.ref().key, object.key());
        EXPECT_EQ(object.ref().generation, object.generation());
        EXPECT_EQ(view.tenant_id(), kTenantA);
        EXPECT_EQ(view.key(), object.key());
    }
}

TEST_F(TenantIterationTest, LeavingACursorEarlyReleasesItsStripe) {
    MasterService service(MultiTenantConfig());
    const auto context = PrepareSimpleSegment(service);
    PutKeys(service, context.client_id, kTenantA, "a", 16);

    int seen = 0;
    for (auto object : NamespaceOf(service, kTenantA)->objects.ReadCursor()) {
        (void)object;
        if (++seen == 3) {
            break;
        }
    }
    EXPECT_EQ(seen, 3);
    // Every stripe is free again, so writes to every key go through.
    for (int i = 0; i < 16; ++i) {
        EXPECT_TRUE(service.Remove("a" + std::to_string(i), kTenantA, true)
                        .has_value());
    }
}

TEST_F(TenantIterationTest, RemoveByRegexStaysInItsTenant) {
    MasterService service(MultiTenantConfig());
    const auto context = PrepareSimpleSegment(service);
    PutKeys(service, context.client_id, kTenantA, "match_", 4);
    PutKeys(service, context.client_id, kTenantA, "keep_", 2);
    PutKeys(service, context.client_id, kTenantB, "match_", 3);

    auto removed = service.RemoveByRegex("^match_", kTenantA, /*force=*/true);
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(removed.value(), 4);
    EXPECT_EQ(KeysOf(service, kTenantA),
              (std::set<std::string>{"keep_0", "keep_1"}));
    EXPECT_EQ(KeysOf(service, kTenantB).size(), 3u);
}

TEST_F(TenantIterationTest, RemoveByPrefixesIsLiteralScopedAndCountsOnce) {
    MasterService service(MultiTenantConfig());
    const auto context = PrepareSimpleSegment(service);
    PutKeys(service, context.client_id, kTenantA, "session.1/sample/", 3);
    PutKeys(service, context.client_id, kTenantA, "session.1/other/", 2);
    PutKeys(service, context.client_id, kTenantA, "session.10/", 1);
    PutKeys(service, context.client_id, kTenantA, "sessionX1/", 1);
    PutKeys(service, context.client_id, kTenantB, "session.1/", 2);

    const std::vector<std::string> prefixes{"session.1/sample/", "session.1/",
                                            "session.1/", "missing/"};
    auto result = service.RemoveByPrefixes(prefixes, kTenantA, true);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(*result, 5);
    EXPECT_EQ(KeysOf(service, kTenantA),
              (std::set<std::string>{"session.10/0", "sessionX1/0"}));
    EXPECT_EQ(KeysOf(service, kTenantB).size(), 2u);
    EXPECT_EQ(service.RemoveByPrefixes(prefixes, kTenantA, true).value(), 0);
}

TEST_F(TenantIterationTest, RemoveByPrefixesRejectsEmptyPrefixBeforeDeleting) {
    MasterService service(MultiTenantConfig());
    const auto context = PrepareSimpleSegment(service);
    PutKeys(service, context.client_id, kTenantA, "session/", 2);
    EXPECT_EQ(service.RemoveByPrefixes({}, kTenantA, true).value(), 0);
    const auto invalid =
        service.RemoveByPrefixes({"session/", ""}, kTenantA, true);
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(KeysOf(service, kTenantA).size(), 2u);
}

TEST_F(TenantIterationTest,
       RemoveByPrefixesChecksInputLimitsBeforeDeletingWideMatch) {
    MasterService service(MultiTenantConfig());
    const auto context = PrepareSimpleSegment(service);
    constexpr int kMatches = 1024;
    PutKeys(service, context.client_id, kTenantA, "wide/", kMatches);
    PutKeys(service, context.client_id, kTenantA, "keep/", 1);
    std::vector<std::string> prefixes(PrefixMatcher::kMaxPrefixes + 1, "wide/");
    auto result = service.RemoveByPrefixes(prefixes, kTenantA, true);
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);

    // Both budgets apply to the raw input, including covered prefixes.
    prefixes.pop_back();
    const size_t other_bytes = (prefixes.size() - 1) * prefixes.front().size();
    prefixes.back().resize(PrefixMatcher::kMaxTotalBytes - other_bytes + 1,
                           'x');
    result = service.RemoveByPrefixes(prefixes, kTenantA, true);
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);

    prefixes.back().pop_back();  // Exactly at both limits.
    result = service.RemoveByPrefixes(prefixes, kTenantA, true);
    ASSERT_TRUE(result);
    EXPECT_EQ(*result, kMatches);
    EXPECT_EQ(KeysOf(service, kTenantA), (std::set<std::string>{"keep/0"}));
}

TEST_F(TenantIterationTest,
       RemoveByPrefixesPreservesLeasesAndIncompleteWrites) {
    MasterService service(MultiTenantConfig());
    const auto context = PrepareSimpleSegment(service);
    PutKeys(service, context.client_id, kTenantA, "session/", 2);
    ASSERT_TRUE(service.GetReplicaList("session/0", kTenantA).has_value());
    ASSERT_TRUE(service.GetReplicaList("session/1", kTenantA).has_value());
    ASSERT_TRUE(service
                    .PutStart(context.client_id, "session/pending", kTenantA,
                              1024, OneMemoryReplica())
                    .has_value());
    EXPECT_EQ(service.RemoveByPrefixes({"session/"}, kTenantA, false).value(),
              0);
    EXPECT_EQ(service.RemoveByPrefixes({"session/"}, kTenantA, true).value(),
              2);
    EXPECT_EQ(KeysOf(service, kTenantA),
              (std::set<std::string>{"session/pending"}));
}

TEST_F(TenantIterationTest, RemoveAllWalksEveryTenant) {
    MasterService service(MultiTenantConfig());
    const auto context = PrepareSimpleSegment(service);
    PutKeys(service, context.client_id, kTenantA, "a", 5);
    PutKeys(service, context.client_id, kTenantB, "b", 7);

    EXPECT_EQ(service.RemoveAll(/*force=*/true), 12);
    std::vector<TenantId> left;
    MasterServiceTestPeer(service).VisitNamespaces(
        [&](const TenantId& tenant_id, metadata::Namespace&) {
            left.push_back(tenant_id);
        });
    EXPECT_TRUE(left.empty());
}

TEST_F(TenantIterationTest, RemoveAllLeavesLeasedObjectsUnlessForced) {
    MasterService service(MultiTenantConfig());
    const auto context = PrepareSimpleSegment(service);
    PutKeys(service, context.client_id, kTenantA, "a", 4);
    // A read grants every object a lease.
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(service.GetReplicaList("a" + std::to_string(i), kTenantA)
                        .has_value());
    }

    EXPECT_EQ(service.RemoveAll(kTenantA), 0);
    EXPECT_EQ(KeysOf(service, kTenantA).size(), 4u);
    EXPECT_EQ(service.RemoveAll(kTenantA, /*force=*/true), 4);
}

TEST_F(TenantIterationTest, TheDiscardSweepListsTheKeysItMayActOn) {
    MasterService service(MultiTenantConfig());
    const auto context = PrepareSimpleSegment(service);
    PutKeys(service, context.client_id, kTenantA, "done_", 3);
    for (const auto& [tenant_id, key] :
         {std::pair{kTenantA, "pending_a"}, std::pair{kTenantB, "pending_b"}}) {
        ASSERT_TRUE(service
                        .PutStart(context.client_id, key, tenant_id, 1024,
                                  OneMemoryReplica())
                        .has_value());
    }

    MasterServiceTestPeer peer(service);
    // The keys of one tenant the sweep may act on.
    const auto discard_sweep_keys = [&](const TenantId& tenant_id) {
        const metadata::Namespace* ns = NamespaceOf(service, tenant_id);
        return ns == nullptr ? std::vector<std::string>{}
                             : MasterServiceTestPeer::DiscardSweepKeys(*ns);
    };
    EXPECT_EQ(discard_sweep_keys(kTenantA),
              std::vector<std::string>{"pending_a"});
    EXPECT_EQ(discard_sweep_keys(kTenantB),
              std::vector<std::string>{"pending_b"});
    EXPECT_TRUE(discard_sweep_keys(kTenantC).empty());

    // The expiry sweep of one tenant leaves the others' writes alone.
    peer.DiscardExpiredProcessingReplicas(
        kTenantA, std::chrono::system_clock::time_point::max());
    EXPECT_TRUE(discard_sweep_keys(kTenantA).empty());
    EXPECT_EQ(KeysOf(service, kTenantA),
              (std::set<std::string>{"done_0", "done_1", "done_2"}));
    EXPECT_EQ(discard_sweep_keys(kTenantB),
              std::vector<std::string>{"pending_b"});
}

TEST_F(TenantIterationTest, MemoryEvictionCoversEveryTenant) {
    auto config = MultiTenantConfig();
    config.default_kv_lease_ttl = 1;
    MasterService service(config);
    const auto context = PrepareSimpleSegment(service);
    PutKeys(service, context.client_id, kTenantA, "a", 4);
    PutKeys(service, context.client_id, kTenantB, "b", 6);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);

    EXPECT_TRUE(KeysOf(service, kTenantA).empty());
    EXPECT_TRUE(KeysOf(service, kTenantB).empty());
}

TEST(PrefixMatcherTest, LiteralUnionAndDirectoryBoundaries) {
    const auto matcher =
        PrefixMatcher::Create({"session-B/", "session-A/sample-0/",
                               "session-A/", "session-A/", "literal.[/"});
    ASSERT_TRUE(matcher);
    for (const auto& key :
         {"session-A/", "session-A/sample-0/chunk", "session-A/sample-1/chunk",
          "session-B/chunk", "literal.[/chunk"}) {
        EXPECT_TRUE(matcher->Matches(key)) << key;
    }
    for (const auto& key : {"", "session-A", "session-A2/chunk", "session-C/",
                            "xsession-A/chunk", "literalX[/chunk"}) {
        EXPECT_FALSE(matcher->Matches(key)) << key;
    }
}

TEST(PrefixMatcherTest, CoveredPrefixDoesNotHideItsParent) {
    const auto matcher = PrefixMatcher::Create({"a/b/", "a/", "a/b/c/"});
    ASSERT_TRUE(matcher);
    EXPECT_TRUE(matcher->Matches("a/c/chunk"));
    EXPECT_FALSE(matcher->Matches("a0/chunk"));
}

TEST(PrefixMatcherTest, EmptyListAndInvalidEmptyPrefix) {
    const auto empty = PrefixMatcher::Create({});
    ASSERT_TRUE(empty);
    EXPECT_FALSE(empty->Matches("anything"));
    EXPECT_FALSE(PrefixMatcher::Create({"valid/", ""}));
}

TEST(PrefixMatcherTest, LargePrefixSet) {
    std::vector<std::string> prefixes;
    for (size_t i = 0; i < 4096; ++i) {
        prefixes.push_back("batch/session-" + std::to_string(i) + "/");
    }
    const auto matcher = PrefixMatcher::Create(prefixes);
    ASSERT_TRUE(matcher);
    for (const auto& prefix : prefixes) {
        EXPECT_TRUE(
            matcher->Matches(prefix + "sample/request/r3/chunk-000000"));
    }
    EXPECT_FALSE(matcher->Matches("batch/session-4096/chunk"));
}

TEST(PrefixMatcherTest, AgreesWithLiteralUnionForOverlappingPrefixes) {
    RandomEngine rng(20261121);
    const auto text = [&] {
        std::string result;
        for (size_t i = 0, n = randomUniform<size_t>(1, 8, rng); i < n; ++i) {
            result += "ab/.["[randomIndex(5, rng)];
        }
        return result;
    };
    for (int iteration = 0; iteration < 100; ++iteration) {
        std::vector<std::string> prefixes;
        for (int i = 0; i < 50; ++i) prefixes.push_back(text());
        const auto matcher = PrefixMatcher::Create(prefixes);
        ASSERT_TRUE(matcher);
        for (int i = 0; i < 100; ++i) {
            const auto key = text();
            EXPECT_EQ(
                matcher->Matches(key),
                std::any_of(prefixes.begin(), prefixes.end(),
                            [&](const auto& p) { return key.starts_with(p); }));
        }
    }
}

}  // namespace mooncake::test
