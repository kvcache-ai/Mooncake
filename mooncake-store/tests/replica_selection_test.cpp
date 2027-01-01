// Copyright 2025 Mooncake Authors
//
// Unit tests for replica_selection.h: verifies the base type+locality policy is
// unchanged, and that the opt-in remote-replica scoring picks a better remote
// MEMORY replica instead of the first one the master happened to return
// (issue #2516).

#include "replica_selection.h"
#include "client_service.h"
#include "topology.h"
#include "transfer_engine.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <optional>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

namespace mooncake {
namespace {

// Build a COMPLETE MEMORY replica descriptor with the given endpoint/protocol.
Replica::Descriptor MakeMemory(const std::string& endpoint,
                               const std::string& protocol,
                               ReplicaStatus status = ReplicaStatus::COMPLETE) {
    Replica::Descriptor d;
    d.id = 0;
    MemoryDescriptor mem;
    mem.buffer_descriptor.size_ = 1024;
    mem.buffer_descriptor.buffer_address_ = 0x1000;
    mem.buffer_descriptor.protocol_ = protocol;
    mem.buffer_descriptor.transport_endpoint_ = endpoint;
    d.descriptor_variant = mem;
    d.status = status;
    return d;
}

Replica::Descriptor MakeNoF(const std::string& endpoint,
                            ReplicaStatus status = ReplicaStatus::COMPLETE) {
    Replica::Descriptor d;
    d.id = 0;
    NoFDescriptor nof;
    nof.buffer_descriptor.size_ = 1024;
    nof.buffer_descriptor.buffer_address_ = 0x2000;
    nof.buffer_descriptor.protocol_ = "nvmeof";
    nof.buffer_descriptor.transport_endpoint_ = endpoint;
    d.descriptor_variant = nof;
    d.status = status;
    return d;
}

Replica::Descriptor MakeDisk(const std::string& path) {
    Replica::Descriptor d;
    d.id = 0;
    d.descriptor_variant = DiskDescriptor{path, 1024};
    d.status = ReplicaStatus::COMPLETE;
    return d;
}

Replica::Descriptor MakeLocalDisk(const std::string& endpoint) {
    Replica::Descriptor d;
    d.id = 0;
    LocalDiskDescriptor local_disk;
    local_disk.object_size = 1024;
    local_disk.transport_endpoint = endpoint;
    d.descriptor_variant = local_disk;
    d.status = ReplicaStatus::COMPLETE;
    return d;
}

Replica::Descriptor MakeDfs(const std::string& path) {
    Replica::Descriptor d;
    d.id = 0;
    d.descriptor_variant = DistributedFSDescriptor{path, 0, 1024, 4096, 0};
    d.status = ReplicaStatus::COMPLETE;
    return d;
}

// Restore the environment and injected scorer between tests. The cached
// environment setting intentionally remains fixed for the process lifetime.
class ReplicaSelectionTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (const char* value = std::getenv("MC_STORE_REPLICA_SCORING")) {
            original_env_ = value;
        }
    }

    void TearDown() override {
        SetRemoteReplicaScorer(nullptr);
        if (original_env_.has_value()) {
            EXPECT_EQ(
                setenv("MC_STORE_REPLICA_SCORING", original_env_->c_str(), 1),
                0);
        } else {
            EXPECT_EQ(unsetenv("MC_STORE_REPLICA_SCORING"), 0);
        }
    }

   private:
    std::optional<std::string> original_env_;
};

TEST_F(ReplicaSelectionTest, SharedKvPrecedesFileFallbacksRegardlessOfOrder) {
    Replica::Descriptor shared;
    shared.descriptor_variant = SharedKvDescriptor{1024, 7};
    shared.status = ReplicaStatus::COMPLETE;
    for (bool shared_first : {false, true}) {
        std::vector<Replica::Descriptor> replicas = {
            MakeDisk("/disk"), MakeDfs("/dfs"), MakeLocalDisk("local")};
        if (shared_first)
            replicas.insert(replicas.begin(), shared);
        else
            replicas.push_back(shared);
        const auto* selected = SelectBestReplica(replicas, {});
        ASSERT_NE(selected, nullptr);
        EXPECT_TRUE(selected->is_shared_kv_replica());
        EXPECT_EQ(selected->get_shared_kv_descriptor().allocation_id, 7);
    }
}

// --- Base policy (scoring off): behaviour must be unchanged --------------

TEST_F(ReplicaSelectionTest, LocalMemoryAlwaysWins) {
    std::unordered_set<std::string> local = {"nodeB"};
    std::vector<Replica::Descriptor> reps = {
        MakeMemory("nodeA", "rdma"),
        MakeMemory("nodeB", "tcp"),  // local, slower protocol
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_EQ(
        sel->get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "nodeB");  // locality beats protocol
}

// Regression for issue #3658: a complete local MEMORY replica must win over a
// complete local NOF replica regardless of the order they appear in the list.
// ObjectMetadata preserves insertion order, and promotion appends a new MEMORY
// replica to existing metadata, so a MEMORY replica may legally appear after a
// NOF replica. The session planner supports MEMORY and DFS, but not NOF, so
// selecting NOF here would regress a session that has a usable MEMORY replica.
TEST_F(ReplicaSelectionTest, LocalMemoryBeatsLocalNoFInBothOrders) {
    std::unordered_set<std::string> local = {"memB", "nofB"};

    // local NOF listed before local MEMORY
    std::vector<Replica::Descriptor> nof_first = {
        MakeNoF("nofB"),
        MakeMemory("memB", "tcp"),
    };
    const auto* sel = SelectBestReplica(nof_first, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_TRUE(sel->is_memory_replica());
    EXPECT_EQ(
        sel->get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "memB");

    // local MEMORY listed before local NOF (the previously-correct order)
    std::vector<Replica::Descriptor> mem_first = {
        MakeMemory("memB", "tcp"),
        MakeNoF("nofB"),
    };
    sel = SelectBestReplica(mem_first, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_TRUE(sel->is_memory_replica());
    EXPECT_EQ(
        sel->get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "memB");
}

TEST_F(ReplicaSelectionTest, IncompleteLocalMemoryFallsBackToLocalNoF) {
    // The local MEMORY replica is not readable yet, so the local NOF_SSD one
    // remains the best choice.
    std::unordered_set<std::string> local = {"nodeA"};
    std::vector<Replica::Descriptor> reps = {
        MakeNoF("nodeA"),
        MakeMemory("nodeA", "rdma", ReplicaStatus::PROCESSING),
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_TRUE(sel->is_nof_replica());
}

TEST_F(ReplicaSelectionTest, LocalNoFPrecedesRemoteMemory) {
    // Locality still outranks tier for remote MEMORY replicas.
    std::unordered_set<std::string> local = {"nodeA"};
    std::vector<Replica::Descriptor> reps = {
        MakeNoF("nodeA"),
        MakeMemory("nodeB", "rdma"),
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_TRUE(sel->is_nof_replica());
}

TEST_F(ReplicaSelectionTest, ScoringOffKeepsFirstRemoteMemory) {
    // No scorer injected and env not set -> must return the FIRST remote
    // MEMORY.
    ASSERT_FALSE(RemoteReplicaScoringEnabled());
    std::unordered_set<std::string> local;  // nothing local
    std::vector<Replica::Descriptor> reps = {
        MakeMemory("nodeA", "tcp"),   // first
        MakeMemory("nodeB", "rdma"),  // "better" but must be ignored when off
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_EQ(
        sel->get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "nodeA");
}

// --- Opt-in scoring: pick the better remote replica ---------------------

TEST_F(ReplicaSelectionTest, InjectedScorerPicksLowestScore) {
    // Inject a scorer that prefers "nodeB" regardless of order.
    SetRemoteReplicaScorer([](const Replica::Descriptor& r) {
        const auto& ep =
            r.get_memory_descriptor().buffer_descriptor.transport_endpoint_;
        return ep == "nodeB" ? 0.0 : 10.0;
    });
    ASSERT_TRUE(RemoteReplicaScoringEnabled());

    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeMemory("nodeA", "rdma"),  // first, but higher score
        MakeMemory("nodeB", "rdma"),  // lower score -> should win
        MakeMemory("nodeC", "rdma"),
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_EQ(
        sel->get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "nodeB");
}

TEST_F(ReplicaSelectionTest, BuiltinScorerPrefersRdmaOverTcp) {
    // Built-in scorer active via injected scorer? No — use it directly by
    // enabling through injection of the built-in. Simulate env-on path by
    // injecting the built-in function.
    SetRemoteReplicaScorer(BuiltinRemoteReplicaScore);
    ASSERT_TRUE(RemoteReplicaScoringEnabled());

    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeMemory("nodeA", "tcp"),   // first, but tcp
        MakeMemory("nodeB", "rdma"),  // rdma -> preferred
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_EQ(
        sel->get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "nodeB");
}

TEST_F(ReplicaSelectionTest, BuiltinScorerRanksUnknownAndNonMemory) {
    EXPECT_DOUBLE_EQ(BuiltinRemoteReplicaScore(MakeMemory("nodeA", "ucx")),
                     2.0);
    EXPECT_DOUBLE_EQ(BuiltinRemoteReplicaScore(MakeNoF("nodeB")), 100.0);
}

TEST_F(ReplicaSelectionTest, EnvironmentOptInUsesBuiltinScorer) {
    const char* env = std::getenv("MC_STORE_REPLICA_SCORING");
    if (env == nullptr || std::string(env) != "1") {
        GTEST_SKIP() << "covered by the env-enabled CTest process";
    }

    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeMemory("nodeA", "tcp"),
        MakeMemory("nodeB", "rdma"),
    };

    EXPECT_TRUE(RemoteReplicaScoringEnabled());
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_EQ(sel->get_memory_descriptor().buffer_descriptor.protocol_, "rdma");
}

TEST_F(ReplicaSelectionTest, EnvironmentIsCachedButInjectedScorerRemainsLive) {
    const bool initially_enabled = RemoteReplicaScoringEnabled();
    ASSERT_EQ(
        setenv("MC_STORE_REPLICA_SCORING", initially_enabled ? "0" : "1", 1),
        0);
    EXPECT_EQ(RemoteReplicaScoringEnabled(), initially_enabled);

    SetRemoteReplicaScorer(BuiltinRemoteReplicaScore);
    EXPECT_TRUE(RemoteReplicaScoringEnabled());
    SetRemoteReplicaScorer(nullptr);
    EXPECT_EQ(RemoteReplicaScoringEnabled(), initially_enabled);
}

TEST_F(ReplicaSelectionTest, ScorerTieKeepsMasterOrder) {
    // All equal score -> strictly-less comparison keeps the first one.
    SetRemoteReplicaScorer([](const Replica::Descriptor&) { return 5.0; });
    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeMemory("nodeA", "rdma"),
        MakeMemory("nodeB", "rdma"),
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_EQ(
        sel->get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "nodeA");
}

TEST_F(ReplicaSelectionTest, ScorerSkipsIncompleteReplicas) {
    SetRemoteReplicaScorer([](const Replica::Descriptor& r) {
        const auto& ep =
            r.get_memory_descriptor().buffer_descriptor.transport_endpoint_;
        return ep == "nodeB" ? 0.0 : 10.0;
    });
    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeMemory("nodeA", "rdma"),
        MakeMemory("nodeB", "rdma",
                   ReplicaStatus::PROCESSING),  // best score
                                                // but not ready
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_EQ(
        sel->get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "nodeA");  // nodeB skipped -> falls back to only COMPLETE one
}

TEST_F(ReplicaSelectionTest, LocalStillWinsWhenScoringOn) {
    SetRemoteReplicaScorer(BuiltinRemoteReplicaScore);
    std::unordered_set<std::string> local = {"nodeB"};
    std::vector<Replica::Descriptor> reps = {
        MakeMemory("nodeA", "rdma"),  // remote, best protocol
        MakeMemory("nodeB", "tcp"),   // local -> must still win over scoring
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_EQ(
        sel->get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "nodeB");
}

TEST_F(ReplicaSelectionTest, PickBestRemoteMemoryCanFindNoCandidate) {
    SetRemoteReplicaScorer(BuiltinRemoteReplicaScore);
    std::unordered_set<std::string> local = {"nodeA"};
    std::vector<Replica::Descriptor> reps = {
        MakeMemory("nodeA", "rdma"),
        MakeMemory("nodeB", "rdma", ReplicaStatus::PROCESSING),
        MakeNoF("nodeC"),
    };
    EXPECT_EQ(PickBestRemoteMemory(reps, local), nullptr);
}

// --- Non-MEMORY fallbacks: preserve the complete historical policy -------

TEST_F(ReplicaSelectionTest, LocalNoFPrecedesRemoteNoF) {
    std::unordered_set<std::string> local = {"nodeB"};
    std::vector<Replica::Descriptor> reps = {
        MakeNoF("nodeA"),
        MakeNoF("nodeB"),
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_EQ(sel->get_nof_descriptor().buffer_descriptor.transport_endpoint_,
              "nodeB");
}

TEST_F(ReplicaSelectionTest, RemoteNoFFallbackKeepsMasterOrder) {
    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeNoF("nodeA"),
        MakeNoF("nodeB"),
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_EQ(sel->get_nof_descriptor().buffer_descriptor.transport_endpoint_,
              "nodeA");
}

TEST_F(ReplicaSelectionTest, LocalDiskPrecedesDisk) {
    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeDisk("/remote/object"),
        MakeLocalDisk("nodeA"),
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_TRUE(sel->is_local_disk_replica());
}

TEST_F(ReplicaSelectionTest, DiskIsLastCompleteFallback) {
    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeDisk("/remote/object"),
        MakeMemory("nodeA", "rdma", ReplicaStatus::FAILED),
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_TRUE(sel->is_disk_replica());
}

TEST_F(ReplicaSelectionTest, DfsPrecedesDisk) {
    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeDisk("/remote/object"),
        MakeDfs("/dfs/object"),
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_TRUE(sel->is_dfs_replica());
}

TEST_F(ReplicaSelectionTest, LocalDiskPrecedesDfs) {
    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeDfs("/dfs/object"),
        MakeLocalDisk("nodeA"),
    };
    const auto* sel = SelectBestReplica(reps, local);
    ASSERT_NE(sel, nullptr);
    EXPECT_TRUE(sel->is_local_disk_replica());
}

TEST_F(ReplicaSelectionTest, NoCompleteReplicaReturnsNull) {
    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeMemory("nodeA", "rdma", ReplicaStatus::PROCESSING),
        MakeNoF("nodeB", ReplicaStatus::FAILED),
    };
    EXPECT_EQ(SelectBestReplica(reps, local), nullptr);
}

// --- Concurrency: verify no data race on SetRemoteReplicaScorer vs reads ---

TEST_F(ReplicaSelectionTest, ConcurrentSetAndSelectIsRaceFree) {
    constexpr int kIterations = 50000;
    constexpr int kReaderThreads = 4;

    std::unordered_set<std::string> local;
    std::vector<Replica::Descriptor> reps = {
        MakeMemory("nodeA", "tcp"),
        MakeMemory("nodeB", "rdma"),
        MakeMemory("nodeC", "rdma"),
    };

    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::atomic<bool> selection_failed{false};
    std::atomic<int> read_count{0};

    auto wait_for_start = [&] {
        ready.fetch_add(1, std::memory_order_release);
        while (!start.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    };

    // Writer: repeatedly swap scorers while readers are active.
    std::thread writer([&] {
        wait_for_start();
        for (int i = 0; i < kIterations; ++i) {
            if (i % 2 == 0) {
                SetRemoteReplicaScorer([](const Replica::Descriptor& r) {
                    const auto& proto =
                        r.get_memory_descriptor().buffer_descriptor.protocol_;
                    return proto == "rdma" ? 0.0 : 10.0;
                });
            } else {
                SetRemoteReplicaScorer(nullptr);
            }
        }
    });

    // Readers: call SelectBestReplica (which reads the scorer) concurrently.
    std::vector<std::thread> readers;
    for (int t = 0; t < kReaderThreads; ++t) {
        readers.emplace_back([&] {
            wait_for_start();
            for (int i = 0; i < kIterations; ++i) {
                const auto* sel = SelectBestReplica(reps, local);
                if (sel == nullptr) {
                    selection_failed.store(true, std::memory_order_relaxed);
                }
                read_count.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    while (ready.load(std::memory_order_acquire) < kReaderThreads + 1) {
        std::this_thread::yield();
    }
    start.store(true, std::memory_order_release);

    writer.join();
    for (auto& r : readers) r.join();

    EXPECT_FALSE(selection_failed.load());
    EXPECT_EQ(read_count.load(), kIterations * kReaderThreads);
}

}  // namespace

TEST_F(ReplicaSelectionTest, CachedCandidatesReselectForCurrentDestination) {
    auto first = MakeMemory("store-a", "rdma");
    first.get_memory_descriptor().locality = SegmentLocality{7, {"mlx5_0"}};
    auto second = MakeMemory("store-b", "rdma");
    second.get_memory_descriptor().locality = SegmentLocality{0, {"mlx5_1"}};
    std::vector<Replica::Descriptor> replicas{first, second};
    const auto cached = RetainMemoryReadCandidates(replicas, first, true);
    ASSERT_EQ(cached.size(), 2);
    Topology topology;
    ASSERT_EQ(topology.parse(R"({"cuda:0":[["mlx5_0"],[]],
                                 "cuda:1":[["mlx5_1"],[]]})"),
              0);
    const std::vector<SegmentBufferInfo> buffers{{0x10000, 4096, "cuda:0"},
                                                 {0x20000, 4096, "cuda:1"}};
    const auto infer = Client::MakeHcaAffinity(topology, buffers);
    for (const auto address : {0x10000, 0x20000, 0x10000}) {
        const std::vector<Slice> slices{
            {reinterpret_cast<void*>(address), 1024}};
        const auto hcas = infer(slices);
        const auto* selected = SelectBestReplica(cached, {}, hcas);
        ASSERT_TRUE(selected);
        EXPECT_EQ(selected->get_memory_descriptor()
                      .buffer_descriptor.transport_endpoint_,
                  address == 0x10000 ? "store-a" : "store-b");
    }
    // MEMORY siblings stay available for peer failover even when HCA affinity
    // is off (Type-1: dead peer, healthy sibling).
    EXPECT_EQ(RetainMemoryReadCandidates(replicas, first, false).size(), 2);
}

TEST_F(ReplicaSelectionTest, RetainMemorySiblingsWithoutAffinity) {
    auto first = MakeMemory("store-a", "rdma");
    auto second = MakeMemory("store-b", "rdma");
    second.id = 1;
    const std::vector<Replica::Descriptor> replicas{first, second};
    const auto kept = RetainMemoryReadCandidates(replicas, first, false);
    ASSERT_EQ(kept.size(), 2);
    EXPECT_EQ(
        kept[0].get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "store-a");
    EXPECT_EQ(
        kept[1].get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "store-b");
    EXPECT_EQ(PeerReplicaEndpoint(first), "store-a");
    EXPECT_TRUE(PeerReplicaEndpoint(MakeDisk("file")).empty());
}

TEST_F(ReplicaSelectionTest, AffinityOffKeepsOneSibling) {
    auto first = MakeMemory("store-a", "rdma");
    auto second = MakeMemory("store-b", "rdma");
    second.id = 1;
    auto third = MakeMemory("store-c", "rdma");
    third.id = 2;
    const std::vector<Replica::Descriptor> replicas{first, second, third};
    const auto kept = RetainMemoryReadCandidates(replicas, first, false);
    ASSERT_EQ(kept.size(), 2u);
    EXPECT_EQ(
        kept[1].get_memory_descriptor().buffer_descriptor.transport_endpoint_,
        "store-b");
    EXPECT_EQ(RetainMemoryReadCandidates(replicas, first, true).size(), 3u);
    EXPECT_EQ(RetainMemoryReadCandidates({first}, first, false).size(), 1u);
}

TEST_F(ReplicaSelectionTest, HcaReadPreferenceKeepsLocalityAndUsableFallbacks) {
    auto wrong = MakeMemory("local", "rdma");
    wrong.get_memory_descriptor().locality = SegmentLocality{0, {"mlx5_1"}};
    auto match = MakeMemory("local", "rdma");
    match.id = 1;
    match.get_memory_descriptor().locality = SegmentLocality{7, {"mlx5_0"}};
    std::vector<Replica::Descriptor> replicas{wrong, match};
    EXPECT_EQ(SelectBestReplica(replicas, {"local"}, {"mlx5_0"})->id, 1);
    replicas[1].status = ReplicaStatus::PROCESSING;
    EXPECT_EQ(SelectBestReplica(replicas, {"local"}, {"mlx5_0"})->id, 0);
    auto unknown = MakeMemory("remote", "rdma");
    unknown.id = 2;
    replicas = {wrong, unknown};
    EXPECT_EQ(SelectBestReplica(replicas, {}, {"mlx5_0"})->id, 2);
    // Host locality remains the primary policy; affinity ranks memory within
    // it.
    EXPECT_EQ(SelectBestReplica(replicas, {"local"}, {"mlx5_0"})->id, 0);
}

TEST_F(ReplicaSelectionTest, AffinityDoesNotEnableProtocolScoring) {
    if (RemoteReplicaScoringEnabled()) GTEST_SKIP();
    const std::vector<Replica::Descriptor> replicas{
        MakeMemory("first", "tcp"), MakeMemory("second", "rdma")};
    EXPECT_EQ(SelectBestReplica(replicas, {}, {"mlx5_0"}), &replicas[0]);
}

TEST_F(ReplicaSelectionTest, RetentionPreservesMediumAndObjectSize) {
    auto chosen = MakeMemory("a", "rdma");
    auto oversized = MakeMemory("b", "rdma");
    oversized.get_memory_descriptor().buffer_descriptor.size_ *= 2;
    const std::vector<Replica::Descriptor> replicas{
        chosen, oversized,
        MakeMemory("pending", "rdma", ReplicaStatus::PROCESSING),
        MakeDisk("file")};
    EXPECT_EQ(RetainMemoryReadCandidates(replicas, chosen, true).size(), 1);
    const auto disk = replicas.back();
    auto selected = RetainMemoryReadCandidates(replicas, disk, true);
    ASSERT_EQ(selected.size(), 1);
    EXPECT_TRUE(selected.front().is_disk_replica());
}

}  // namespace mooncake
