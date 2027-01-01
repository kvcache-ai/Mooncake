#include "master_service_test_fixture.h"

#include <map>
#include <random>
#include <set>
#include <thread>

namespace mooncake::test {

// The tree alone, without a policy or a master.
TEST(PrefixSnapshotIndexTest, ReportsHowManyChildrenChanged) {
    metadata::PrefixSnapshotIndex index;
    using Changes = std::multiset<std::string>;  // "id:before>after"
    const auto text = [](const auto& changes) {
        const auto count = [](std::optional<uint32_t> children) {
            return children ? std::to_string(*children) : "-";
        };
        Changes out;
        for (const auto& [snapshot, before, after] : changes) {
            out.insert(snapshot->id + ":" + count(before) + ">" + count(after));
        }
        return out;
    };
    const auto commit = [&](const std::string& id, const std::string& parent) {
        const auto committed = index.Commit({id, parent, {}, {}});
        return committed ? text(committed->changes) : Changes{};
    };
    EXPECT_EQ(commit("p", ""), Changes{"p:->0"});
    EXPECT_EQ(commit("q", ""), Changes{"q:->0"});
    EXPECT_EQ(commit("x", "p"), (Changes{"x:->0", "p:0>1"}));
    // A known id keeps its place, so no cycle can form.
    const auto before = index.Chain("x").back();
    EXPECT_EQ(commit("x", "q"), (Changes{"x:0>-", "x:->0"}));
    EXPECT_EQ(commit("p", "x"), (Changes{"p:1>-", "p:->1"}));
    // It was committed again since the caller read its objects.
    EXPECT_TRUE(index.EraseLeaf(before).empty());
    EXPECT_EQ(commit("y", "z"), Changes{});  // z is unknown
    const auto x = index.Chain("x");
    EXPECT_TRUE(index.EraseLeaf(x.front()).empty());  // has a child
    const auto erased = index.EraseLeaf(x.back());
    EXPECT_EQ(text(erased), (Changes{"x:0>-", "p:1>0"}));
    EXPECT_TRUE(index.EraseLeaf(x.back()).empty());  // gone
}

TEST(PrefixSnapshotIndexTest, FindsKnownIdsDeepestFirstAndTheirChains) {
    metadata::PrefixSnapshotIndex index;
    for (const auto& [id, parent] :
         {std::pair{"a", ""}, {"b", "a"}, {"e", "b"}}) {
        ASSERT_TRUE(index.Commit({id, parent, {}, {}}));
    }
    std::string known, chain;
    for (const auto& [snapshot, i] : index.Known("abce", 1)) {
        known += snapshot->id + std::to_string(i);
    }
    for (const auto& snapshot : index.Chain("e")) chain += snapshot->id;
    EXPECT_EQ(known, "e3b1a0");
    EXPECT_EQ(chain, "abe");
}

// The policy alone, without a tree or a master.
class SnapshotEvictionPolicyTest : public ::testing::Test {
   protected:
    using Ref = metadata::PrefixSnapshotRef;
    using Children = std::optional<uint32_t>;
    static Ref Make(std::vector<std::string> states) {
        return std::make_shared<const PrefixSnapshot>(
            PrefixSnapshot{"id", "", {}, std::move(states)});
    }
    void Apply(const Ref& snapshot, Children before, Children after) {
        policy_.Apply({{snapshot, before, after}});
    }
    metadata::SnapshotEvictionPolicy policy_;
};

TEST_F(SnapshotEvictionPolicyTest, ASnapshotWithOneChildGoesFirst) {
    const Ref a = Make({"s"});
    Apply(a, {}, 0);
    EXPECT_FALSE(policy_.EvictFirst("s"));
    Apply(a, 0, 1);
    EXPECT_TRUE(policy_.EvictFirst("s"));
    Apply(a, 1, 2);
    EXPECT_FALSE(policy_.EvictFirst("s"));
    Apply(a, 2, 3);
    EXPECT_FALSE(policy_.EvictFirst("s"));
    Apply(a, 3, {});
    EXPECT_TRUE(policy_.EvictFirst("s"));
}

TEST_F(SnapshotEvictionPolicyTest, ASharedStateGoesFirstOnceAllAreSuperseded) {
    const Ref a = Make({"s", "t"}), b = Make({"s"});
    policy_.Apply({{a, {}, 0}, {b, {}, 0}});
    Apply(a, 0, 1);
    EXPECT_FALSE(policy_.EvictFirst("s"));
    EXPECT_TRUE(policy_.EvictFirst("t"));
    Apply(b, 0, 1);
    EXPECT_TRUE(policy_.EvictFirst("s"));
}

TEST_F(SnapshotEvictionPolicyTest, ChangesMayArriveInAnyOrder) {
    const Ref a = Make({"s"});
    Apply(a, 0, 1);
    Apply(a, 1, 2);
    Apply(a, {}, 0);
    EXPECT_FALSE(policy_.EvictFirst("s"));
    Apply(a, 2, 1);
    EXPECT_TRUE(policy_.EvictFirst("s"));
}

// Tree, policy and objects together, through the calls of the master.
class PrefixSnapshotTest : public MasterServiceTest {
   protected:
    void SetUp() override {
        MasterServiceTest::SetUp();
        // Without a lease every object is evictable, in the order of its last
        // read, as soon as it is stored.
        service_ = std::make_unique<MasterService>(
            MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build());
        client_ = PrepareSimpleSegment(*service_).client_id;
    }

    void Put(const std::vector<std::string>& keys) {
        for (const auto& key : keys) {
            if (!Exists(key)) PutCompletedObject(*service_, client_, key, {});
        }
    }
    // Snapshot "a" owns KV "k:a" and state "s:a"; ids are one byte.
    static PrefixSnapshot Make(const std::string& id,
                               const std::string& parent) {
        return {id, parent, {"k:" + id}, {"s:" + id}};
    }
    ErrorCode Commit(const PrefixSnapshot& snapshot) {
        const auto result = service_->CommitPrefixSnapshot(snapshot, tenant_);
        return result ? ErrorCode::OK : result.error();
    }
    void PutAndCommit(const std::string& id, const std::string& parent) {
        Put({"k:" + id, "s:" + id});
        ASSERT_EQ(Commit(Make(id, parent)), ErrorCode::OK);
    }
    // How many of `ids` end with the snapshot found.
    int Match(const std::string& ids, bool lease = true) {
        return service_->MatchPrefixSnapshot(ids, 1, lease, tenant_).value();
    }
    bool Exists(const std::string& key) {
        return service_->ProbeKey(key, tenant_).value();
    }
    void Remove(const std::string& key) {
        ASSERT_TRUE(service_->Remove(key, tenant_, /*force=*/true));
    }
    void Evict(double ratio) {
        MasterServiceTestPeer(*service_).RunBatchEvictForTesting(ratio, ratio);
    }
    // Eviction ranks reads in buckets of 100 ms.
    static void NextRank() {
        std::this_thread::sleep_for(std::chrono::milliseconds(120));
    }

    const TenantId tenant_ = TenantId::Default();
    std::unique_ptr<MasterService> service_;
    UUID client_;
};

TEST_F(PrefixSnapshotTest, MatchReturnsTheDeepestUsableCandidate) {
    PutAndCommit("a", "");
    PutAndCommit("b", "a");
    PutAndCommit("c", "b");
    EXPECT_EQ(Match("abcx"), 3);
    EXPECT_EQ(Match("ab"), 2);
    EXPECT_EQ(Match("xy"), 0);
    Remove("s:c");  // cannot resume at c, but at b
    EXPECT_EQ(Match("abcx"), 2);
    Remove("k:b");  // breaks the chain of b and c
    EXPECT_EQ(Match("abcx"), 1);
}

TEST_F(PrefixSnapshotTest, MatchFallsBackToASnapshotOfAnotherChain) {
    PutAndCommit("a", "");
    PutAndCommit("c", "a");  // a long prompt
    PutAndCommit("b", "a");  // one that branches off before c
    Remove("s:c");
    EXPECT_EQ(Match("abc"), 2);
}

TEST_F(PrefixSnapshotTest, MatchLeasesNoStateOfAnotherSnapshot) {
    PutAndCommit("a", "");
    PutAndCommit("b", "a");
    PutAndCommit("d", "a");
    Put({"w"});
    ASSERT_EQ(Commit({"c", "b", {"k:b"}, {"s:b", "w"}}), ErrorCode::OK);
    Remove("w");  // c lost one state and keeps the other.
    auto& ns = MasterServiceTestPeer(*service_).GetOrCreateNamespace(tenant_);
    const auto lease = [&](const std::string& key) {
        return ns.objects.Write(key)->metadata().EvictionDeadline();
    };
    const auto kv_a = lease("k:a"), kv_d = lease("k:d");
    const auto state_a = lease("s:a"), state_b = lease("s:b");
    const auto state_d = lease("s:d");
    NextRank();
    EXPECT_EQ(Match("adc", /*lease=*/false), 2);
    EXPECT_EQ(lease("k:a"), kv_a);
    EXPECT_EQ(lease("s:d"), state_d);
    EXPECT_EQ(Match("adc", /*lease=*/true), 2);
    EXPECT_GT(lease("k:a"), kv_a);
    EXPECT_GT(lease("k:d"), kv_d);
    EXPECT_GT(lease("s:d"), state_d);
    EXPECT_EQ(lease("s:a"), state_a);
    EXPECT_EQ(lease("s:b"), state_b);
}

TEST_F(PrefixSnapshotTest, ACommitTakesNoLease) {
    service_ = std::make_unique<MasterService>(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    client_ = PrepareSimpleSegment(*service_).client_id;
    PutAndCommit("a", "");
    PutAndCommit("b", "a");
    Evict(1.0);
    for (const auto* key : {"k:a", "s:a", "k:b", "s:b"}) {
        EXPECT_FALSE(Exists(key)) << key;
    }
}

TEST_F(PrefixSnapshotTest, CommitIsAllOrNothing) {
    Put({"k:a"});
    EXPECT_EQ(Commit(Make("a", "")), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(Match("a"), 0);
    PutAndCommit("a", "");
    Put({"k:b", "s:b"});
    EXPECT_EQ(Commit(Make("b", "x")), ErrorCode::OBJECT_NOT_FOUND);
    Remove("k:a");
    EXPECT_EQ(Commit(Make("b", "a")), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(Match("ab"), 0);
}

TEST_F(PrefixSnapshotTest, AnEmptySnapshotIsRejected) {
    EXPECT_EQ(Commit({"a", "", {}, {}}), ErrorCode::INVALID_PARAMS);
}

TEST_F(PrefixSnapshotTest, StoringLostObjectsAgainRepairsAChain) {
    PutAndCommit("a", "");
    PutAndCommit("b", "a");
    PutAndCommit("c", "b");
    Remove("k:a");
    Remove("s:a");
    Remove("s:b");
    ASSERT_EQ(Match("abc"), 0);
    // A request that found nothing stores all it computed and commits its end.
    Put({"k:a"});
    EXPECT_EQ(Commit({"c", "", {"k:a", "k:b", "k:c"}, {"s:c"}}), ErrorCode::OK);
    EXPECT_EQ(Match("abc"), 3);
}

TEST_F(PrefixSnapshotTest, ASupersededStateStoredAgainStillGoesFirst) {
    PutAndCommit("x", "");
    NextRank();
    PutAndCommit("a", "");
    PutAndCommit("b", "a");
    Remove("s:a");
    PutAndCommit("a", "");
    Evict(1.0 / 6);
    EXPECT_FALSE(Exists("s:a"));
    EXPECT_EQ(Match("x", false), 1);
}

TEST_F(PrefixSnapshotTest, SupersededStateIsEvictedFirst) {
    PutAndCommit("x", "");
    NextRank();
    PutAndCommit("a", "");
    PutAndCommit("b", "a");
    // x is older, but a chain has moved on from a.
    Evict(1.0 / 6);
    EXPECT_FALSE(Exists("s:a"));
    EXPECT_EQ(Match("x", false), 1);
    EXPECT_EQ(Match("ab", false), 2);
}

TEST_F(PrefixSnapshotTest, ForkPointsAreNotSuperseded) {
    PutAndCommit("x", "");
    NextRank();
    PutAndCommit("a", "");
    PutAndCommit("b", "a");
    PutAndCommit("c", "a");
    Evict(2.0 / 8);
    EXPECT_EQ(Match("x", false), 0);
    EXPECT_EQ(Match("a", false), 1);
}

TEST_F(PrefixSnapshotTest, AStateThatIsNeededKeepsItsPrefixAge) {
    PutAndCommit("x", "");
    NextRank();
    ReplicateConfig config;
    config.prefix_positions = std::vector<uint64_t>{100000};
    PutCompletedObject(*service_, client_, "s:a", config);
    PutAndCommit("a", "");
    // x is older, but s:a is far into its prefix.
    Evict(1.0 / 4);
    EXPECT_FALSE(Exists("s:a"));
    EXPECT_EQ(Match("x", false), 1);
}

TEST_F(PrefixSnapshotTest, AStateOfAnotherSizeIsAnOrdinaryObject) {
    PutAndCommit("x", "");
    NextRank();
    PutAndCommit("a", "");
    PutAndCommit("b", "a");
    // Drops the object and publishes a new one under the same lock.
    ASSERT_TRUE(service_->UpsertStart(client_, "s:a", tenant_, 4096, {}));
    ASSERT_TRUE(
        service_->UpsertEnd(client_, "s:a", tenant_, ReplicaType::MEMORY));
    Evict(1.0 / 6);
    EXPECT_TRUE(Exists("s:a"));
    EXPECT_EQ(Match("x", false), 0);
}

TEST_F(PrefixSnapshotTest, SupersededStatesKeepTheirLease) {
    service_ = std::make_unique<MasterService>(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(2000).build());
    client_ = PrepareSimpleSegment(*service_).client_id;
    PutAndCommit("x", "");
    ASSERT_EQ(Match("x"), 1);
    NextRank();
    PutAndCommit("a", "");
    ASSERT_EQ(Match("a"), 1);
    PutAndCommit("b", "a");
    ASSERT_EQ(Match("ab"), 2);
    Evict(1.0);
    EXPECT_TRUE(Exists("s:a"));
    std::this_thread::sleep_for(std::chrono::milliseconds(2200));
    Evict(1.0 / 6);
    EXPECT_FALSE(Exists("s:a"));
    EXPECT_EQ(Match("x", false), 1);
}

TEST_F(PrefixSnapshotTest, SoftPinsAndGroupsOutrankSuperseded) {
    ReplicateConfig pinned, grouped;
    pinned.soft_pin_action = SoftPinAction::ENABLE;
    grouped.group_ids = std::vector<std::string>{"g"};
    for (const auto& config : {pinned, grouped}) {
        PutAndCommit("x", "");
        NextRank();
        PutCompletedObject(*service_, client_, "s:a", config);
        PutAndCommit("a", "");
        PutAndCommit("b", "a");
        Evict(1.0 / 6);
        EXPECT_TRUE(Exists("s:a"));
        EXPECT_EQ(Match("x", false), 0);
        (void)service_->RemoveAll(tenant_, /*force=*/true);
    }
}

// Overlapping windows: w2 is a state of both a and b.
TEST_F(PrefixSnapshotTest, AStateTheChildSharesIsNotSuperseded) {
    PutAndCommit("x", "");
    NextRank();
    Put({"k:a", "k:b", "w1", "w2", "w3"});
    const PrefixSnapshot a{"a", "", {"k:a"}, {"w1", "w2"}};
    ASSERT_EQ(Commit(a), ErrorCode::OK);
    ASSERT_EQ(Commit({"b", "a", {"k:b"}, {"w2", "w3"}}), ErrorCode::OK);
    ASSERT_EQ(Commit(a), ErrorCode::OK);  // another request, up to a only
    Evict(2.0 / 7);
    EXPECT_FALSE(Exists("w1"));
    EXPECT_EQ(Match("ab", false), 2);
}

TEST_F(PrefixSnapshotTest, ACommitAgainStillNeedsTheFirstKeys) {
    PutAndCommit("a", "");
    Put({"k:c", "s:c"});
    ASSERT_EQ(Commit({"c", "", {"k:a", "k:c"}, {"s:c"}}), ErrorCode::OK);
    ASSERT_EQ(Commit(Make("c", "a")), ErrorCode::OK);
    Remove("k:a");
    EXPECT_EQ(Match("ac"), 0);
}

TEST_F(PrefixSnapshotTest, ACommitAgainTakesTheNewStates) {
    PutAndCommit("a", "");
    Remove("s:a");
    Put({"t:a"});
    ASSERT_EQ(Commit({"a", "", {"k:a"}, {"t:a"}}), ErrorCode::OK);
    EXPECT_EQ(Match("a"), 1);
}

TEST_F(PrefixSnapshotTest, DeadChainsDoNotAccumulate) {
    constexpr int kWorkers = 8, kChains = 200, kDepth = 20;
    const auto id = [](int chain, int depth) {
        return std::to_string(chain) + "-" + std::to_string(depth);
    };
    std::vector<std::thread> workers;
    for (int w = 0; w < kWorkers; ++w) {
        workers.emplace_back([&, w] {
            for (int i = w; i < kChains; i += kWorkers) {
                for (int d = 0; d < kDepth; ++d) {
                    PutAndCommit(id(i, d), d ? id(i, d - 1) : "");
                }
                for (int d = 0; d < kDepth; ++d) {
                    Remove("k:" + id(i, d));
                    Remove("s:" + id(i, d));
                }
            }
        });
    }
    for (auto& worker : workers) worker.join();
    const auto& index = MasterServiceTestPeer(*service_)
                            .GetOrCreateNamespace(tenant_)
                            .snapshots;
    int left = 0;
    for (int i = 0; i < kChains; ++i) {
        for (int d = 0; d < kDepth; ++d) left += !index.Chain(id(i, d)).empty();
    }
    EXPECT_LE(left, 2 * kWorkers * kDepth);
}

TEST_F(PrefixSnapshotTest, AParentIsNeededAgainOnceItsFollowerIsLost) {
    // Losing states or KV alone is enough to lose the follower.
    for (const std::string lost : {"s:", "k:"}) {
        PutAndCommit("x" + lost, "");
        NextRank();
        PutAndCommit("a" + lost, "");
        PutAndCommit("b" + lost, "a" + lost);
        Remove(lost + "b" + lost);
        for (const std::string id : {"p", "q", "r", "s"}) {
            PutAndCommit(id + lost, "");
        }
        Evict(1.0 / 13);
        EXPECT_TRUE(Exists("s:a" + lost));
        (void)service_->RemoveAll(tenant_, /*force=*/true);
    }
}

TEST_F(PrefixSnapshotTest, ASnapshotStaysWhileAnObjectIsWrittenAgain) {
    PutAndCommit("a", "");
    ASSERT_TRUE(service_->UpsertStart(client_, "s:a", tenant_, 1024, {}));
    for (const auto* id : {"p", "q", "r", "s"}) PutAndCommit(id, "");
    EXPECT_EQ(Match("a"), 0);
    ASSERT_TRUE(
        service_->UpsertEnd(client_, "s:a", tenant_, ReplicaType::MEMORY));
    EXPECT_EQ(Match("a"), 1);
}

TEST_F(PrefixSnapshotTest, RacingCommitsLeaveEveryStateRankedByItsNeed) {
    // Snapshots share states, get children and lose KV while others commit.
    constexpr int kWorkers = 8, kEach = 4, kStates = 20;
    auto& ns = MasterServiceTestPeer(*service_).GetOrCreateNamespace(tenant_);
    for (int round = 0; round < 100; ++round) {
        const auto id = [&](int i) {
            return std::to_string(round) + "-" + std::to_string(i);
        };
        for (int i = 0; i < kWorkers * kEach; ++i) Put({"k:" + id(i)});
        for (int i = 0; i < kStates; ++i) Put({"s:" + id(i)});
        std::vector<std::thread> workers;
        for (int w = 0; w < kWorkers; ++w) {
            workers.emplace_back([&, w] {
                std::minstd_rand random(round * kWorkers + w + 1);
                for (int i = w; i < kWorkers * kEach; i += kWorkers) {
                    auto snapshot = Make(id(i), i ? id(random() % i) : "");
                    if (random() % 4 == 0) snapshot.parent.clear();
                    snapshot.state_keys = {"s:" + id(random() % kStates),
                                           "s:" + id(random() % kStates)};
                    if (Commit(snapshot) == ErrorCode::OK &&
                        random() % 4 == 0) {
                        (void)service_->Remove("k:" + id(i), tenant_, true);
                    }
                }
            });
        }
        for (auto& worker : workers) worker.join();
        // The rule, worked out again from the tree.
        std::map<std::string, int> children;
        for (int i = 0; i < kWorkers * kEach; ++i) {
            const auto chain = ns.snapshots.Chain(id(i));
            if (chain.size() > 1) ++children[chain[chain.size() - 2]->id];
        }
        std::set<std::string> needed, seen;
        for (int i = 0; i < kWorkers * kEach; ++i) {
            const auto chain = ns.snapshots.Chain(id(i));
            if (chain.empty()) continue;
            const auto& states = chain.back()->state_keys;
            seen.insert(states.begin(), states.end());
            if (children[id(i)] == 1) continue;
            needed.insert(states.begin(), states.end());
        }
        for (const auto& key : seen) {
            const bool first =
                ns.objects.Write(key)->owner_state().eviction_age_ms != 0;
            EXPECT_EQ(first, !needed.contains(key)) << key;
        }
    }
}

TEST_F(PrefixSnapshotTest, CommitsMatchesAndEvictionRunTogether) {
    std::atomic<bool> stop{false};
    std::thread evictor([&] {
        while (!stop) Evict(0.2);
    });
    std::vector<std::thread> workers;
    for (int w = 0; w < 8; ++w) {
        workers.emplace_back([&, w] {
            const std::string root = "r" + std::to_string(w % 2);
            for (int i = 0; i < 300; ++i) {
                const std::string id =
                    std::to_string(w) + "-" + std::to_string(i % 20);
                for (const auto& name : {root, id}) {
                    for (const auto& key : {"k:" + name, "s:" + name}) {
                        if (service_->PutStart(client_, key, tenant_, 1024,
                                               {})) {
                            (void)service_->PutEnd(client_, key, tenant_,
                                                   ReplicaType::MEMORY);
                        }
                    }
                }
                (void)Commit(Make(root, ""));
                (void)Commit(Make(id, root));
                (void)service_->MatchPrefixSnapshot(id, id.size(), true,
                                                    tenant_);
            }
        });
    }
    for (auto& worker : workers) worker.join();
    stop = true;
    evictor.join();
    for (int i = 0; i < 2; ++i) PutAndCommit(i ? "b" : "a", i ? "a" : "");
    EXPECT_EQ(Match("ab"), 2);
}

}  // namespace mooncake::test
