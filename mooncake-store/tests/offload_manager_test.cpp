#include "offload/offload_manager.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "allocator.h"
#include "client_session_registry.h"

namespace mooncake {
namespace {

using Clock = std::chrono::system_clock;
using SteadyClock = std::chrono::steady_clock;
using Pushed = OffloadManager::StartResult;

class OffloadManagerTest : public ::testing::Test {
   protected:
    struct ClientFixture {
        UUID client_id;
        std::string segment_name;
        std::shared_ptr<OffsetBufferAllocator> allocator;
        ClientSessionSharedPtr session;
    };

    ClientFixture AddClient(UUID client_id, std::string segment_name,
                            uint64_t base_addr) {
        {
            auto reg = sessions_.BeginRegistration(client_id);
            EXPECT_TRUE(reg.has_value());
            reg->Commit();
        }
        auto guard = sessions_.TryAcquireServingSession(client_id);
        EXPECT_TRUE(guard.has_value());
        auto allocator = std::make_shared<OffsetBufferAllocator>(
            segment_name, base_addr, 16 * 1024 * 1024, segment_name, "tcp");
        {
            std::lock_guard lock(owners_mu_);
            segment_owners_[segment_name] = client_id;
        }
        return ClientFixture{
            .client_id = client_id,
            .segment_name = std::move(segment_name),
            .allocator = std::move(allocator),
            .session = guard->Session(),
        };
    }

    Replica MakeMemoryReplica(const ClientFixture& client, size_t size = 128) {
        auto buf = client.allocator->allocate(size);
        EXPECT_NE(buf, nullptr);
        buf->bindSegmentLifetime(SegmentLifetime(client.session));
        return Replica(std::move(buf), ReplicaStatus::COMPLETE);
    }

    OffloadManager MakeManager(
        bool ordered = false,
        std::chrono::seconds timeout = std::chrono::seconds(600),
        size_t queue_limit = 100) {
        OffloadConfig config;
        config.enable_offload = true;
        config.offloading_queue_limit = queue_limit;
        return OffloadManager(
            [this](std::string_view seg) -> std::optional<UUID> {
                std::lock_guard lock(owners_mu_);
                auto it = segment_owners_.find(std::string(seg));
                if (it == segment_owners_.end()) {
                    return std::nullopt;
                }
                return it->second;
            },
            config, timeout, ordered);
    }

    static OffloadManager::StartOptions UntrackedOpts(
        size_t pending_limit = 10, bool best_effort = false) {
        OffloadManager::StartOptions opts;
        opts.enqueue.pending_limit = pending_limit;
        opts.best_effort_mirrors = best_effort;
        return opts;
    }

    static OffloadManager::StartOptions TrackedOpts(
        size_t max_inflight = 0, std::chrono::milliseconds stall_window = {},
        Clock::time_point expires_at = {}, bool managed_weight = false,
        std::optional<uint64_t> weight_op = std::nullopt) {
        OffloadManager::StartOptions opts;
        opts.enqueue.pending_limit = 100;
        opts.enqueue.track = true;
        opts.enqueue.max_inflight = max_inflight;
        opts.enqueue.stall_window = stall_window;
        opts.enqueue.expires_at = expires_at;
        opts.managed_weight = managed_weight;
        opts.weight_operation_id = weight_op;
        return opts;
    }

    static OffloadManager::ClientOffloadState StateOf(
        const OffloadManager& mgr, const UUID& client_id,
        const TenantId* tenant_id = nullptr) {
        for (const auto& state : mgr.GetOffloadStates(tenant_id)) {
            if (state.client_id == client_id) {
                return state;
            }
        }
        ADD_FAILURE() << "client not registered";
        return {};
    }

    static std::vector<std::string> KeysOf(
        const std::vector<OffloadTaskItem>& items) {
        std::vector<std::string> keys;
        keys.reserve(items.size());
        for (const auto& item : items) {
            keys.push_back(item.key);
        }
        return keys;
    }

    ClientSessionRegistry sessions_;
    mutable std::mutex owners_mu_;
    std::unordered_map<std::string, UUID> segment_owners_;
};

TEST_F(OffloadManagerTest, UntrackedOffloadTenantScopedDeduplicatedAndLimited) {
    auto c = AddClient({1, 1}, "seg-1", 0x100000000ULL);
    auto mgr = MakeManager();
    ASSERT_EQ(mgr.RegisterClient(c.client_id, true), ErrorCode::OK);

    Replica r1 = MakeMemoryReplica(c, 128);
    Replica r2 = MakeMemoryReplica(c, 256);
    Replica r3 = MakeMemoryReplica(c, 512);
    Replica* p1 = &r1;
    Replica* p2 = &r2;
    Replica* p3 = &r3;

    auto res1 = mgr.Start(TenantId("tenant-a"), "key",
                          std::span<Replica* const>(&p1, 1), UntrackedOpts(2));
    ASSERT_EQ(res1.result, Pushed::Result::kQueued);
    EXPECT_EQ(res1.token, 0u);
    EXPECT_EQ(r1.get_refcnt(), 1u);
    EXPECT_TRUE(mgr.HasActiveOffload(TenantId("tenant-a"), "key"));

    auto res2 = mgr.Start(TenantId("tenant-b"), "key",
                          std::span<Replica* const>(&p2, 1), UntrackedOpts(2));
    ASSERT_EQ(res2.result, Pushed::Result::kQueued);
    EXPECT_EQ(r2.get_refcnt(), 1u);

    // Duplicate scoped key is rejected without pinning r3.
    auto dup = mgr.Start(TenantId("tenant-a"), "key",
                         std::span<Replica* const>(&p3, 1), UntrackedOpts(3));
    EXPECT_EQ(dup.result, Pushed::Result::kRejected);
    EXPECT_EQ(r3.get_refcnt(), 0u);

    // Pending queue limit hit -> kOwnerFull.
    auto full = mgr.Start(TenantId("tenant-c"), "key",
                          std::span<Replica* const>(&p3, 1), UntrackedOpts(2));
    EXPECT_EQ(full.result, Pushed::Result::kOwnerFull);

    // Heartbeat takes pending untracked tasks; pins remain until CompleteCopy.
    auto hb = mgr.HandleHeartbeat(c.client_id, true);
    ASSERT_TRUE(hb.has_value());
    EXPECT_FALSE(hb->tracked_ended);
    ASSERT_EQ(hb->tasks.size(), 2u);
    EXPECT_EQ(r1.get_refcnt(), 1u);
    EXPECT_EQ(r2.get_refcnt(), 1u);
    EXPECT_TRUE(mgr.HasActiveOffload(TenantId("tenant-a"), "key"));

    // CompleteCopy releases pin and clears active state.
    auto ack = mgr.CompleteCopy(c.client_id, TenantId("tenant-a"), "key", 0,
                                /*succeeded=*/true);
    EXPECT_TRUE(ack.matched);
    EXPECT_TRUE(ack.task_ended);
    EXPECT_FALSE(ack.evict_copy);
    EXPECT_EQ(r1.get_refcnt(), 0u);
    EXPECT_FALSE(mgr.HasActiveOffload(TenantId("tenant-a"), "key"));
    EXPECT_TRUE(mgr.HasActiveOffload(TenantId("tenant-b"), "key"));
}

TEST_F(OffloadManagerTest, OrderedOffloadsDeliverInEnqueueOrder) {
    auto c = AddClient({2, 1}, "seg-ord", 0x120000000ULL);
    auto mgr = MakeManager(/*ordered=*/true);
    ASSERT_EQ(mgr.RegisterClient(c.client_id, true), ErrorCode::OK);

    std::vector<Replica> replicas;
    std::vector<std::string> expected;
    replicas.reserve(16);
    for (int i = 0; i < 16; ++i) {
        replicas.push_back(MakeMemoryReplica(c, 64));
    }
    for (int i = 0; i < 16; ++i) {
        std::string key = "k_" + std::to_string((i * 7 + 3) % 16);
        Replica* p = &replicas[i];
        ASSERT_EQ(mgr.Start(TenantId("t"), key,
                            std::span<Replica* const>(&p, 1), UntrackedOpts(32))
                      .result,
                  Pushed::Result::kQueued);
        expected.push_back(key);
    }

    // Cancel two middle entries and verify remaining order is preserved.
    ASSERT_TRUE(mgr.TryCancelPending(TenantId("t"), expected[3]));
    ASSERT_TRUE(mgr.TryCancelPending(TenantId("t"), expected[10]));
    expected.erase(expected.begin() + 10);
    expected.erase(expected.begin() + 3);

    auto hb = mgr.HandleHeartbeat(c.client_id, true);
    ASSERT_TRUE(hb.has_value());
    EXPECT_EQ(KeysOf(hb->tasks), expected);
}

TEST_F(OffloadManagerTest,
       DisabledHeartbeatEndsPendingKeepsInFlightAndReleasesPins) {
    auto c = AddClient({3, 1}, "seg-dis", 0x140000000ULL);
    auto mgr = MakeManager();
    ASSERT_EQ(mgr.RegisterClient(c.client_id, true), ErrorCode::OK);

    Replica r_inflight = MakeMemoryReplica(c, 128);
    Replica r_pending = MakeMemoryReplica(c, 128);
    Replica* p_in = &r_inflight;
    Replica* p_pend = &r_pending;

    auto t_in = mgr.Start(TenantId("t"), "in_flight",
                          std::span<Replica* const>(&p_in, 1), TrackedOpts(10));
    ASSERT_EQ(t_in.result, Pushed::Result::kQueued);
    ASSERT_NE(t_in.token, 0u);
    auto hb1 = mgr.HandleHeartbeat(c.client_id, true);
    ASSERT_TRUE(hb1.has_value());
    ASSERT_EQ(hb1->tasks.size(), 1u);

    auto t_pend =
        mgr.Start(TenantId("t"), "pending",
                  std::span<Replica* const>(&p_pend, 1), TrackedOpts(10));
    ASSERT_EQ(t_pend.result, Pushed::Result::kQueued);
    EXPECT_EQ(r_pending.get_refcnt(), 1u);

    // Disable offloading: pending task ends & unpins; in-flight stays active.
    auto hb2 = mgr.HandleHeartbeat(c.client_id, false);
    ASSERT_TRUE(hb2.has_value());
    EXPECT_TRUE(hb2->tasks.empty());
    EXPECT_TRUE(hb2->tracked_ended);  // tracked pending ended
    ASSERT_EQ(hb2->ended_keys.size(), 1u);
    EXPECT_EQ(hb2->ended_keys[0].key, "pending");
    EXPECT_FALSE(mgr.HasActiveOffload(TenantId("t"), "pending"));
    EXPECT_EQ(r_pending.get_refcnt(), 0u);
    EXPECT_TRUE(mgr.HasActiveOffload(TenantId("t"), "in_flight"));
    EXPECT_EQ(r_inflight.get_refcnt(), 1u);

    auto state = StateOf(mgr, c.client_id);
    EXPECT_FALSE(state.offloading_enabled);
    EXPECT_EQ(state.pending_objects, 0u);
    EXPECT_EQ(state.inflight_objects, 1u);

    // Further enqueues are rejected while disabled.
    auto rej =
        mgr.Start(TenantId("t"), "after_disable",
                  std::span<Replica* const>(&p_pend, 1), TrackedOpts(10));
    EXPECT_EQ(rej.result, Pushed::Result::kRejected);
}

TEST_F(OffloadManagerTest, TrackedOffloadEnforcesTokenAndCountsByTenant) {
    auto c = AddClient({4, 1}, "seg-tok", 0x160000000ULL);
    auto mgr = MakeManager();
    ASSERT_EQ(mgr.RegisterClient(c.client_id, true), ErrorCode::OK);

    Replica ra = MakeMemoryReplica(c, 100);
    Replica rb = MakeMemoryReplica(c, 200);
    Replica rc = MakeMemoryReplica(c, 300);

    const auto now = Clock::now();
    constexpr auto kStallWindow = std::chrono::milliseconds(30'000);
    auto opts = TrackedOpts(/*max_inflight=*/2, kStallWindow);
    Replica* pra = &ra;
    auto pa = mgr.Start(TenantId("ta"), "ka",
                        std::span<Replica* const>(&pra, 1), opts, now);
    ASSERT_EQ(pa.result, Pushed::Result::kQueued);
    ASSERT_NE(pa.token, 0u);
    EXPECT_FALSE(mgr.AllFull(2, kStallWindow));

    Replica* prb = &rb;
    auto pb = mgr.Start(TenantId("tb"), "kb",
                        std::span<Replica* const>(&prb, 1), opts, now);
    ASSERT_EQ(pb.result, Pushed::Result::kQueued);
    EXPECT_TRUE(mgr.AllFull(2, kStallWindow));

    Replica* prc = &rc;
    auto pc = mgr.Start(TenantId("ta"), "kc",
                        std::span<Replica* const>(&prc, 1), opts, now);
    EXPECT_EQ(pc.result, Pushed::Result::kOwnerFull);

    // Tenant-filtered states.
    const TenantId ta("ta");
    const TenantId tb("tb");
    EXPECT_EQ(StateOf(mgr, c.client_id, &ta).pending_bytes, 100u);
    EXPECT_EQ(StateOf(mgr, c.client_id, &tb).pending_bytes, 200u);

    auto hb = mgr.HandleHeartbeat(c.client_id, true);
    ASSERT_TRUE(hb.has_value());
    ASSERT_EQ(hb->tasks.size(), 2u);
    EXPECT_EQ(StateOf(mgr, c.client_id).inflight_objects, 2u);

    // Stale token is ignored; task and pin stay intact.
    auto stale = mgr.CompleteCopy(c.client_id, ta, "ka", pa.token + 999, true);
    EXPECT_FALSE(stale.matched);
    EXPECT_FALSE(stale.tracked_ended);
    EXPECT_TRUE(mgr.HasActiveOffload(ta, "ka"));
    EXPECT_EQ(ra.get_refcnt(), 1u);

    // Matching token completes copy, releases pin, and restores room.
    auto ok = mgr.CompleteCopy(c.client_id, ta, "ka", pa.token, true);
    EXPECT_TRUE(ok.matched);
    EXPECT_TRUE(ok.task_ended);
    EXPECT_TRUE(ok.evict_copy);
    EXPECT_TRUE(ok.tracked_ended);
    EXPECT_EQ(ok.queued_at, now);
    EXPECT_EQ(ra.get_refcnt(), 0u);
    EXPECT_FALSE(mgr.HasActiveOffload(ta, "ka"));
    EXPECT_FALSE(mgr.AllFull(2, kStallWindow));
}

TEST_F(OffloadManagerTest, TryCancelPendingIsStrictAllOrNothingAcrossMirrors) {
    auto c1 = AddClient({5, 1}, "seg-m1", 0x180000000ULL);
    auto c2 = AddClient({5, 2}, "seg-m2", 0x1a0000000ULL);
    auto mgr = MakeManager();
    ASSERT_EQ(mgr.RegisterClient(c1.client_id, true), ErrorCode::OK);
    ASSERT_EQ(mgr.RegisterClient(c2.client_id, true), ErrorCode::OK);

    Replica r1 = MakeMemoryReplica(c1, 128);
    Replica r2 = MakeMemoryReplica(c2, 128);
    Replica* mirrors[2] = {&r1, &r2};

    // Both pending -> TryCancelPending succeeds atomically.
    ASSERT_EQ(
        mgr.Start(TenantId("t"), "k_both_pending", mirrors, TrackedOpts(10))
            .result,
        Pushed::Result::kQueued);
    EXPECT_EQ(r1.get_refcnt(), 1u);
    EXPECT_EQ(r2.get_refcnt(), 1u);
    EXPECT_TRUE(mgr.TryCancelPending(TenantId("t"), "k_both_pending"));
    EXPECT_FALSE(mgr.HasActiveOffload(TenantId("t"), "k_both_pending"));
    EXPECT_EQ(r1.get_refcnt(), 0u);
    EXPECT_EQ(r2.get_refcnt(), 0u);

    // Take one mirror in flight -> TryCancelPending must fail and leave both
    // mirrors intact.
    auto res =
        mgr.Start(TenantId("t"), "k_half_taken", mirrors, TrackedOpts(10));
    ASSERT_EQ(res.result, Pushed::Result::kQueued);
    auto hb1 = mgr.HandleHeartbeat(c1.client_id, true);
    ASSERT_TRUE(hb1.has_value());
    ASSERT_EQ(hb1->tasks.size(), 1u);

    EXPECT_FALSE(mgr.TryCancelPending(TenantId("t"), "k_half_taken"));
    EXPECT_TRUE(mgr.HasActiveOffload(TenantId("t"), "k_half_taken"));
    EXPECT_EQ(r1.get_refcnt(), 1u);
    EXPECT_EQ(r2.get_refcnt(), 1u);
    EXPECT_EQ(StateOf(mgr, c1.client_id).inflight_objects, 1u);
    EXPECT_EQ(StateOf(mgr, c2.client_id).pending_objects, 1u);
}

TEST_F(OffloadManagerTest,
       DetachOrCancelKeepsSourceUntilLastMirrorEndsAndDropsOutOfLock) {
    auto c1 = AddClient({6, 1}, "seg-d1", 0x1c0000000ULL);
    auto c2 = AddClient({6, 2}, "seg-d2", 0x1e0000000ULL);
    auto mgr = MakeManager();
    ASSERT_EQ(mgr.RegisterClient(c1.client_id, true), ErrorCode::OK);
    ASSERT_EQ(mgr.RegisterClient(c2.client_id, true), ErrorCode::OK);

    Replica r1 = MakeMemoryReplica(c1, 128);
    Replica r2 = MakeMemoryReplica(c2, 128);
    Replica* mirrors[2] = {&r1, &r2};

    auto started = mgr.Start(TenantId("t"), "k_det", mirrors, TrackedOpts(10));
    ASSERT_EQ(started.result, Pushed::Result::kQueued);
    ASSERT_EQ(mgr.HandleHeartbeat(c1.client_id, true)->tasks.size(), 1u);
    ASSERT_EQ(mgr.HandleHeartbeat(c2.client_id, true)->tasks.size(), 1u);

    // Non-matching source leaves task untouched.
    bool pop_called = false;
    EXPECT_FALSE(mgr.DetachOrCancel(
        TenantId("t"), "k_det",
        [&](ReplicaID id) {
            // Re-enter OffloadManager inside callback to prove no lock is held.
            EXPECT_TRUE(mgr.HasActiveOffload(TenantId("t"), "k_det"));
            return id == 999999999ULL;
        },
        [&](ReplicaID) -> OffloadManager::DetachedSource {
            pop_called = true;
            return nullptr;
        }));
    EXPECT_FALSE(pop_called);
    EXPECT_TRUE(mgr.HasActiveOffload(TenantId("t"), "k_det"));

    // Matching detach: pop_source runs outside locks, and deleter proves
    // out-of-lock destruction by calling back into OffloadManager.
    std::atomic<bool> deleter_ran{false};
    std::weak_ptr<int> watch;
    EXPECT_TRUE(mgr.DetachOrCancel(
        TenantId("t"), "k_det",
        [&](ReplicaID id) { return id == r1.id() || id == r2.id(); },
        [&](ReplicaID) -> OffloadManager::DetachedSource {
            // Confirm no internal lock is held during pop_source.
            EXPECT_FALSE(mgr.HasActiveOffload(TenantId("t"), "k_det"));
            auto ptr = std::shared_ptr<int>(new int(42), [&](int* p) {
                delete p;
                // Re-enter OffloadManager from inside DetachedSource deleter!
                (void)mgr.HasActiveOffload(TenantId("t"), "k_det");
                (void)mgr.GetOffloadStates();
                deleter_ran.store(true, std::memory_order_release);
            });
            watch = ptr;
            return ptr;
        }));

    // ObjectIndex cleared and ReplicaPins dropped immediately.
    EXPECT_FALSE(mgr.HasActiveOffload(TenantId("t"), "k_det"));
    EXPECT_EQ(r1.get_refcnt(), 0u);
    EXPECT_EQ(r2.get_refcnt(), 0u);
    EXPECT_FALSE(watch.expired());
    EXPECT_EQ(StateOf(mgr, c1.client_id).detached_sources, 1u);
    EXPECT_EQ(StateOf(mgr, c2.client_id).detached_sources, 1u);

    // First mirror finishes: detached source stays alive for second mirror.
    {
        auto ack1 = mgr.CompleteCopy(c1.client_id, TenantId("t"), "k_det",
                                     started.token, true);
        EXPECT_FALSE(ack1.matched);
        EXPECT_TRUE(ack1.tracked_ended);
        EXPECT_NE(ack1.released_detached, nullptr);
    }
    EXPECT_FALSE(watch.expired());
    EXPECT_FALSE(deleter_ran.load(std::memory_order_acquire));

    // Second mirror finishes: AckResult keeps detached source alive until
    // caller drops AckResult outside higher-tier locks.
    {
        auto ack2 = mgr.CompleteCopy(c2.client_id, TenantId("t"), "k_det",
                                     started.token, true);
        EXPECT_TRUE(ack2.tracked_ended);
        EXPECT_NE(ack2.released_detached, nullptr);
        EXPECT_FALSE(watch.expired());
    }
    EXPECT_TRUE(watch.expired());
    EXPECT_TRUE(deleter_ran.load(std::memory_order_acquire));
    EXPECT_EQ(StateOf(mgr, c1.client_id).detached_sources, 0u);
    EXPECT_EQ(StateOf(mgr, c2.client_id).detached_sources, 0u);
}

TEST_F(OffloadManagerTest,
       UnregisterClientCleansPendingInFlightAndDropsDetachedOutOfLock) {
    auto c = AddClient({7, 1}, "seg-unreg", 0x200000000ULL);
    auto mgr = MakeManager();
    ASSERT_EQ(mgr.RegisterClient(c.client_id, true), ErrorCode::OK);

    Replica r_in = MakeMemoryReplica(c, 128);
    Replica r_pend = MakeMemoryReplica(c, 128);
    Replica* p_in = &r_in;
    Replica* p_pend = &r_pend;

    ASSERT_EQ(mgr.Start(TenantId("t"), "k_in",
                        std::span<Replica* const>(&p_in, 1), TrackedOpts(10))
                  .result,
              Pushed::Result::kQueued);
    ASSERT_EQ(mgr.HandleHeartbeat(c.client_id, true)->tasks.size(), 1u);
    ASSERT_EQ(mgr.Start(TenantId("t"), "k_pend",
                        std::span<Replica* const>(&p_pend, 1), TrackedOpts(10))
                  .result,
              Pushed::Result::kQueued);

    std::atomic<bool> deleter_ran{false};
    ASSERT_TRUE(mgr.DetachOrCancel(
        TenantId("t"), "k_in", {},
        [&](ReplicaID) -> OffloadManager::DetachedSource {
            return std::shared_ptr<int>(new int(7), [&](int* p) {
                delete p;
                (void)mgr.GetOffloadStates();
                deleter_ran.store(true, std::memory_order_release);
            });
        }));

    auto ended = mgr.UnregisterClient(c.client_id);
    ASSERT_TRUE(ended.has_value());
    EXPECT_TRUE(ended->tracked_ended);
    ASSERT_EQ(ended->ended_keys.size(), 1u);
    EXPECT_EQ(ended->ended_keys[0].key, "k_pend");
    EXPECT_TRUE(deleter_ran.load(std::memory_order_acquire));
    EXPECT_FALSE(mgr.HasActiveOffload(TenantId("t"), "k_pend"));
    EXPECT_EQ(r_pend.get_refcnt(), 0u);
    EXPECT_FALSE(mgr.UnregisterClient(c.client_id).has_value());
}

TEST_F(OffloadManagerTest, ManagedWeightAttachConflictAndNackBackoff) {
    auto c = AddClient({8, 1}, "seg-wt", 0x220000000ULL);
    auto mgr = MakeManager();
    ASSERT_EQ(mgr.RegisterClient(c.client_id, true), ErrorCode::OK);

    EXPECT_EQ(mgr.TryAttachWeightOp(TenantId("t"), "w", 10),
              OffloadManager::WeightAttach::kNoTask);

    Replica r = MakeMemoryReplica(c, 128);
    Replica* p = &r;
    auto started =
        mgr.Start(TenantId("t"), "w", std::span<Replica* const>(&p, 1),
                  TrackedOpts(0, {}, {}, /*managed_weight=*/true,
                              /*weight_op=*/std::nullopt));
    ASSERT_EQ(started.result, Pushed::Result::kQueued);

    EXPECT_EQ(mgr.TryAttachWeightOp(TenantId("t"), "w", 10),
              OffloadManager::WeightAttach::kAttached);
    EXPECT_EQ(mgr.TryAttachWeightOp(TenantId("t"), "w", 10),
              OffloadManager::WeightAttach::kAttached);
    EXPECT_EQ(mgr.TryAttachWeightOp(TenantId("t"), "w", 20),
              OffloadManager::WeightAttach::kConflict);

    ASSERT_EQ(mgr.HandleHeartbeat(c.client_id, true)->tasks.size(), 1u);
    const auto now = Clock::now();
    auto nack =
        mgr.CompleteCopy(c.client_id, TenantId("t"), "w", started.token,
                         /*succeeded=*/false, now + std::chrono::seconds(30));
    EXPECT_TRUE(nack.matched);
    EXPECT_TRUE(nack.task_ended);
    EXPECT_FALSE(nack.evict_copy);  // managed_weight == true
    EXPECT_EQ(nack.failed_weight_operation_id, 10u);
    EXPECT_EQ(r.get_refcnt(), 0u);
    EXPECT_FALSE(mgr.IsRetryDue(TenantId("t"), "w", now));
    EXPECT_TRUE(
        mgr.IsRetryDue(TenantId("t"), "w", now + std::chrono::seconds(60)));
}

TEST_F(OffloadManagerTest, ReapExpiredClearsTrackedUntrackedAndStaleRetries) {
    auto c = AddClient({9, 1}, "seg-reap", 0x240000000ULL);
    auto mgr = MakeManager(/*ordered=*/false, std::chrono::seconds(10));
    ASSERT_EQ(mgr.RegisterClient(c.client_id, true), ErrorCode::OK);

    Replica r_tracked = MakeMemoryReplica(c, 128);
    Replica r_untracked = MakeMemoryReplica(c, 128);
    Replica* pt = &r_tracked;
    Replica* pu = &r_untracked;

    const auto t0 = Clock::now();
    ASSERT_EQ(
        mgr.Start(TenantId("t"), "tracked", std::span<Replica* const>(&pt, 1),
                  TrackedOpts(10, {}, t0 + std::chrono::seconds(10)), t0)
            .result,
        Pushed::Result::kQueued);
    ASSERT_EQ(
        mgr.Start(TenantId("t"), "untracked", std::span<Replica* const>(&pu, 1),
                  UntrackedOpts(10), t0)
            .result,
        Pushed::Result::kQueued);
    mgr.DelayRetry(TenantId("t"), "backed_off", t0 + std::chrono::seconds(5));
    ASSERT_FALSE(mgr.IsRetryDue(TenantId("t"), "backed_off", t0));

    // Take both via heartbeat.
    ASSERT_EQ(mgr.HandleHeartbeat(c.client_id, true)->tasks.size(), 2u);

    // Before expiry: nothing reaped.
    auto early = mgr.ReapExpired(t0 + std::chrono::seconds(3));
    EXPECT_EQ(early.expired_count, 0u);
    EXPECT_FALSE(early.tracked_ended);
    EXPECT_TRUE(early.ended_keys.empty());

    // After expiry: both tracked and untracked expire, pins released, retry
    // map pruned.
    auto late = mgr.ReapExpired(t0 + std::chrono::seconds(20));
    EXPECT_EQ(late.expired_count, 2u);
    EXPECT_TRUE(late.tracked_ended);
    EXPECT_EQ(late.ended_keys.size(), 2u);
    EXPECT_FALSE(mgr.HasActiveOffload(TenantId("t"), "tracked"));
    EXPECT_FALSE(mgr.HasActiveOffload(TenantId("t"), "untracked"));
    EXPECT_EQ(r_tracked.get_refcnt(), 0u);
    EXPECT_EQ(r_untracked.get_refcnt(), 0u);
    // Querying at `t0` (before the `t0 + 5s` backoff) verifies the retry entry
    // was actually erased by ReapExpired, not merely past its deadline.
    EXPECT_TRUE(mgr.IsRetryDue(TenantId("t"), "backed_off", t0));
    EXPECT_EQ(StateOf(mgr, c.client_id).objects(), 0u);
}

TEST_F(OffloadManagerTest, ConcurrentLifecycleRacesStayConsistentAndLeakFree) {
    constexpr int kClients = 4;
    constexpr int kKeys = 24;
    constexpr int kIters = 150;

    std::vector<ClientFixture> clients;
    for (int i = 0; i < kClients; ++i) {
        clients.push_back(AddClient(UUID{100, static_cast<uint64_t>(i + 1)},
                                    "seg-conc-" + std::to_string(i),
                                    0x300000000ULL + i * 0x10000000ULL));
    }
    auto mgr = MakeManager(/*ordered=*/false, std::chrono::seconds(1),
                           /*queue_limit=*/64);
    for (const auto& c : clients) {
        ASSERT_EQ(mgr.RegisterClient(c.client_id, true), ErrorCode::OK);
    }

    // Pre-create one replica per (client, key) so replicas outlive all threads.
    std::vector<std::vector<Replica>> replicas(kClients);
    for (int ci = 0; ci < kClients; ++ci) {
        replicas[ci].reserve(kKeys);
        for (int k = 0; k < kKeys; ++k) {
            replicas[ci].push_back(MakeMemoryReplica(clients[ci], 128));
        }
    }

    std::atomic<int> live_detached{0};
    std::barrier start_gate(5);

    auto start_thread = std::thread([&] {
        start_gate.arrive_and_wait();
        for (int iter = 0; iter < kIters; ++iter) {
            for (int k = 0; k < kKeys; ++k) {
                int ci = (iter + k) % kClients;
                Replica* p = &replicas[ci][k];
                auto opts = TrackedOpts(
                    64, {}, Clock::now() + std::chrono::milliseconds(5));
                (void)mgr.Start(TenantId("t"), "k" + std::to_string(k),
                                std::span<Replica* const>(&p, 1), opts);
            }
        }
    });

    auto hb_thread = std::thread([&] {
        start_gate.arrive_and_wait();
        for (int iter = 0; iter < kIters; ++iter) {
            const auto& c = clients[iter % kClients];
            const bool enable = (iter % 7 != 0);
            auto hb = mgr.HandleHeartbeat(c.client_id, enable);
            if (hb.has_value()) {
                for (const auto& item : hb->tasks) {
                    (void)mgr.CompleteCopy(
                        c.client_id, TenantId(item.tenant_id), item.key,
                        item.token.value_or(0), (iter % 5 != 0));
                }
            }
        }
    });

    auto cancel_detach_thread = std::thread([&] {
        start_gate.arrive_and_wait();
        for (int iter = 0; iter < kIters; ++iter) {
            std::string key = "k" + std::to_string(iter % kKeys);
            if (iter % 2 == 0) {
                (void)mgr.TryCancelPending(TenantId("t"), key);
            } else {
                (void)mgr.DetachOrCancel(
                    TenantId("t"), key, {},
                    [&](ReplicaID) -> OffloadManager::DetachedSource {
                        live_detached.fetch_add(1, std::memory_order_relaxed);
                        return std::shared_ptr<int>(new int(1), [&](int* p) {
                            delete p;
                            live_detached.fetch_sub(1,
                                                    std::memory_order_relaxed);
                        });
                    });
            }
        }
    });

    auto reap_thread = std::thread([&] {
        start_gate.arrive_and_wait();
        for (int iter = 0; iter < kIters; ++iter) {
            (void)mgr.ReapExpired(Clock::now());
            (void)mgr.GetOffloadStates();
        }
    });

    auto lifecycle_thread = std::thread([&] {
        start_gate.arrive_and_wait();
        for (int iter = 0; iter < kIters / 5; ++iter) {
            const auto& c = clients[iter % kClients];
            (void)mgr.UnregisterClient(c.client_id);
            (void)mgr.RegisterClient(c.client_id, true);
        }
    });

    start_thread.join();
    hb_thread.join();
    cancel_detach_thread.join();
    reap_thread.join();
    lifecycle_thread.join();

    // Final cleanup: expire everything and unregister every client.
    (void)mgr.ReapExpired(Clock::now() + std::chrono::hours(1));
    for (const auto& c : clients) {
        (void)mgr.UnregisterClient(c.client_id);
    }

    EXPECT_EQ(live_detached.load(std::memory_order_acquire), 0);
    for (int k = 0; k < kKeys; ++k) {
        EXPECT_FALSE(
            mgr.HasActiveOffload(TenantId("t"), "k" + std::to_string(k)));
    }
    for (int ci = 0; ci < kClients; ++ci) {
        for (int k = 0; k < kKeys; ++k) {
            EXPECT_EQ(replicas[ci][k].get_refcnt(), 0u)
                << "leaked pin ci=" << ci << " k=" << k;
        }
    }
}

TEST_F(OffloadManagerTest, SyncAllFullReflectsQueueLimitAndEnabledState) {
    auto c1 = AddClient(UUID{30, 1}, "seg-sync-1", 0x500000000ULL);
    auto c2 = AddClient(UUID{30, 2}, "seg-sync-2", 0x510000000ULL);
    auto mgr = MakeManager(/*ordered=*/false, std::chrono::seconds(60),
                           /*queue_limit=*/1);

    // No registered clients => no available offload destination.
    EXPECT_TRUE(mgr.AllFull());

    ASSERT_EQ(mgr.RegisterClient(c1.client_id, true), ErrorCode::OK);
    ASSERT_EQ(mgr.RegisterClient(c2.client_id, false), ErrorCode::OK);
    EXPECT_FALSE(mgr.AllFull());

    // Fill c1 to pending_limit=1 while c2 is disabled => all full.
    Replica r1 = MakeMemoryReplica(c1, 128);
    Replica* p1 = &r1;
    ASSERT_TRUE(mgr.Start(TenantId("t"), "k1",
                          std::span<Replica* const>(&p1, 1), UntrackedOpts(1))
                    .queued());
    EXPECT_TRUE(mgr.AllFull());

    // Enable c2 => room available again.
    ASSERT_TRUE(mgr.HandleHeartbeat(c2.client_id, true).has_value());
    EXPECT_FALSE(mgr.AllFull());

    // Disable c2 again => back to all full.
    ASSERT_TRUE(mgr.HandleHeartbeat(c2.client_id, false).has_value());
    EXPECT_TRUE(mgr.AllFull());
}

TEST_F(OffloadManagerTest, ReapExpiredWatermarkDoesNotSkipConcurrentInserts) {
    auto c = AddClient(UUID{31, 1}, "seg-reap-wm", 0x520000000ULL);
    auto mgr = MakeManager(/*ordered=*/false, std::chrono::seconds(60),
                           /*queue_limit=*/512);
    ASSERT_EQ(mgr.RegisterClient(c.client_id, true), ErrorCode::OK);

    constexpr int kRounds = 40;
    constexpr int kKeysPerRound = 16;
    const auto t0 = Clock::time_point{std::chrono::seconds(1000)};

    for (int round = 0; round < kRounds; ++round) {
        const auto due_at = t0 + std::chrono::seconds(round * 1000);
        const auto later_at = due_at + std::chrono::seconds(600);

        std::vector<Replica> due_replicas;
        std::vector<Replica> later_replicas;
        due_replicas.reserve(kKeysPerRound);
        later_replicas.reserve(kKeysPerRound);
        for (int i = 0; i < kKeysPerRound; ++i) {
            due_replicas.push_back(MakeMemoryReplica(c, 64));
            later_replicas.push_back(MakeMemoryReplica(c, 64));
        }

        // Seed due tasks and due retries across shards so ReapExpired sweeps
        // all 256 shards while concurrent Start / DelayRetry insert later ones.
        for (int i = 0; i < kKeysPerRound; ++i) {
            Replica* p = &due_replicas[i];
            auto opts = TrackedOpts(512, {}, due_at);
            ASSERT_TRUE(mgr.Start(TenantId("t"),
                                  "due_" + std::to_string(round) + "_" +
                                      std::to_string(i),
                                  std::span<Replica* const>(&p, 1), opts,
                                  due_at)
                            .queued());
            mgr.DelayRetry(
                TenantId("t"),
                "due_retry_" + std::to_string(round) + "_" + std::to_string(i),
                due_at - std::chrono::seconds(2));
        }

        std::barrier gate(2);
        std::thread reaper([&] {
            gate.arrive_and_wait();
            (void)mgr.ReapExpired(due_at);
        });
        std::thread inserter([&] {
            gate.arrive_and_wait();
            for (int i = 0; i < kKeysPerRound; ++i) {
                Replica* p = &later_replicas[i];
                auto opts = TrackedOpts(512, {}, later_at);
                ASSERT_TRUE(mgr.Start(TenantId("t"),
                                      "later_" + std::to_string(round) + "_" +
                                          std::to_string(i),
                                      std::span<Replica* const>(&p, 1), opts,
                                      due_at)
                                .queued());
                mgr.DelayRetry(TenantId("t"),
                               "later_retry_" + std::to_string(round) + "_" +
                                   std::to_string(i),
                               later_at - std::chrono::seconds(2));
            }
        });
        reaper.join();
        inserter.join();

        // Advance past `later_at`: watermark must NOT have been clobbered to
        // UINT32_MAX, so every `later_*` task and retry is reaped.
        auto reaped = mgr.ReapExpired(later_at + std::chrono::seconds(10));
        EXPECT_EQ(reaped.expired_count, static_cast<size_t>(kKeysPerRound))
            << "round=" << round;
        for (int i = 0; i < kKeysPerRound; ++i) {
            const std::string key =
                "later_" + std::to_string(round) + "_" + std::to_string(i);
            EXPECT_FALSE(mgr.HasActiveOffload(TenantId("t"), key))
                << "round=" << round << " key=" << key;
            EXPECT_EQ(later_replicas[i].get_refcnt(), 0u);
            // Querying at `due_at` (before `later_at - 2s`) verifies the retry
            // entry was actually pruned rather than merely past its deadline.
            EXPECT_TRUE(mgr.IsRetryDue(TenantId("t"),
                                       "later_retry_" + std::to_string(round) +
                                           "_" + std::to_string(i),
                                       due_at));
        }
        EXPECT_EQ(StateOf(mgr, c.client_id).objects(), 0u);
    }
}

TEST_F(OffloadManagerTest,
       ExtractedSourcePinsDropBeforeReturnUnderConcurrentHeartbeat) {
    auto c = AddClient(UUID{32, 1}, "seg-pin-drop", 0x530000000ULL);
    auto mgr = MakeManager(/*ordered=*/false, std::chrono::seconds(60),
                           /*queue_limit=*/512);
    ASSERT_EQ(mgr.RegisterClient(c.client_id, true), ErrorCode::OK);

    constexpr int kKeys = 128;
    constexpr int kRounds = 40;
    std::vector<Replica> replicas;
    replicas.reserve(kKeys);
    for (int i = 0; i < kKeys; ++i) {
        replicas.push_back(MakeMemoryReplica(c, 64));
    }

    std::atomic<bool> stop{false};
    std::thread hb_worker([&] {
        while (!stop.load(std::memory_order_relaxed)) {
            (void)mgr.HandleHeartbeat(c.client_id, true);
        }
    });

    for (int r = 0; r < kRounds; ++r) {
        const auto now = Clock::now();
        std::vector<uint64_t> tokens(kKeys, 0);
        for (int i = 0; i < kKeys; ++i) {
            Replica* p = &replicas[i];
            auto opts = TrackedOpts(512, {}, now + std::chrono::seconds(1));
            opts.enqueue.pending_limit = 512;
            auto pushed =
                mgr.Start(TenantId("t"), "kp_" + std::to_string(i),
                          std::span<Replica* const>(&p, 1), opts, now);
            EXPECT_TRUE(pushed.queued()) << "round=" << r << " i=" << i;
            if (!pushed.queued()) {
                break;
            }
            tokens[i] = pushed.token;
        }
        // Immediately cancel or complete each key while HandleHeartbeat may
        // still hold a temporary shared_ptr<OffloadTask>: ReplicaPin MUST
        // already be released before TryCancelPending / CompleteCopy /
        // ReapExpired returns.
        for (int i = 0; i < kKeys; ++i) {
            if (tokens[i] == 0) {
                continue;
            }
            const std::string key = "kp_" + std::to_string(i);
            if (i % 3 == 0 && mgr.TryCancelPending(TenantId("t"), key)) {
                EXPECT_EQ(replicas[i].get_refcnt(), 0u) << key;
                continue;
            }
            if (i % 3 == 1) {
                auto ack = mgr.CompleteCopy(c.client_id, TenantId("t"), key,
                                            tokens[i], /*succeeded=*/true);
                EXPECT_TRUE(ack.task_ended) << key;
                EXPECT_EQ(replicas[i].get_refcnt(), 0u) << key;
            }
        }
        auto reaped = mgr.ReapExpired(now + std::chrono::seconds(5));
        for (const auto& ek : reaped.ended_keys) {
            const int idx = std::stoi(ek.key.substr(3));
            EXPECT_EQ(replicas[idx].get_refcnt(), 0u) << ek.key;
        }
        for (int i = 0; i < kKeys; ++i) {
            EXPECT_EQ(replicas[i].get_refcnt(), 0u) << "round=" << r;
        }
    }

    stop.store(true, std::memory_order_relaxed);
    hb_worker.join();
}

TEST_F(OffloadManagerTest,
       TwoMirrorTryCancelPendingSucceedsAfterOneClientDisablesOrUnregisters) {
    for (const bool unregister_first : {false, true}) {
        SCOPED_TRACE(unregister_first ? "unregister" : "heartbeat_false");
        auto c1 = AddClient(UUID{40, 1}, "seg-2m-1", 0x600000000ULL);
        auto c2 = AddClient(UUID{40, 2}, "seg-2m-2", 0x610000000ULL);
        auto mgr = MakeManager();
        ASSERT_EQ(mgr.RegisterClient(c1.client_id, true), ErrorCode::OK);
        ASSERT_EQ(mgr.RegisterClient(c2.client_id, true), ErrorCode::OK);

        Replica r1 = MakeMemoryReplica(c1, 64);
        Replica r2 = MakeMemoryReplica(c2, 64);
        Replica* sources[2] = {&r1, &r2};

        auto opts = UntrackedOpts(100);
        opts.best_effort_mirrors = true;
        ASSERT_EQ(
            mgr.Start(TenantId("t"), "k2m",
                      std::span<Replica* const>(sources, 2), opts, Clock::now())
                .result,
            Pushed::Result::kQueued);
        ASSERT_EQ(r1.get_refcnt(), 1u);
        ASSERT_EQ(r2.get_refcnt(), 1u);

        // End mirror 0 on c1 without delivering any mirror to a worker.
        if (unregister_first) {
            ASSERT_TRUE(mgr.UnregisterClient(c1.client_id).has_value());
        } else {
            auto hb = mgr.HandleHeartbeat(c1.client_id, false);
            ASSERT_TRUE(hb.has_value());
            EXPECT_TRUE(hb->tasks.empty());
        }

        // Mirror 1 on c2 is still pending (never delivered), so
        // TryCancelPending must still succeed and release all pins/counters.
        EXPECT_TRUE(mgr.TryCancelPending(TenantId("t"), "k2m"));
        EXPECT_FALSE(mgr.HasActiveOffload(TenantId("t"), "k2m"));
        EXPECT_EQ(r1.get_refcnt(), 0u);
        EXPECT_EQ(r2.get_refcnt(), 0u);
        // Subsequent heartbeat on c2 must deliver nothing.
        auto hb2 = mgr.HandleHeartbeat(c2.client_id, true);
        ASSERT_TRUE(hb2.has_value());
        EXPECT_TRUE(hb2->tasks.empty());
        // Verify pending_size on c2 (and c1 if still registered) is cleanly 0
        // (neither leaked nor double-decremented to SIZE_MAX).
        Replica r2_check = MakeMemoryReplica(c2, 64);
        Replica* p2 = &r2_check;
        EXPECT_EQ(mgr.Start(TenantId("t"), "k2m_after",
                            std::span<Replica* const>(&p2, 1),
                            UntrackedOpts(/*pending_limit=*/1), Clock::now())
                      .result,
                  Pushed::Result::kQueued);
        EXPECT_TRUE(mgr.TryCancelPending(TenantId("t"), "k2m_after"));
        if (!unregister_first) {
            ASSERT_TRUE(mgr.HandleHeartbeat(c1.client_id, true).has_value());
            Replica r1_check = MakeMemoryReplica(c1, 64);
            Replica* p1 = &r1_check;
            EXPECT_EQ(
                mgr.Start(TenantId("t"), "k1m_after",
                          std::span<Replica* const>(&p1, 1),
                          UntrackedOpts(/*pending_limit=*/1), Clock::now())
                    .result,
                Pushed::Result::kQueued);
            EXPECT_TRUE(mgr.TryCancelPending(TenantId("t"), "k1m_after"));
        }
    }
}

TEST_F(OffloadManagerTest, AllFullRespectsZeroStallWindow) {
    auto c = AddClient(UUID{41, 1}, "seg-zero-stall", 0x620000000ULL);
    auto mgr = MakeManager(/*ordered=*/false, std::chrono::seconds(60),
                           /*queue_limit=*/16);
    ASSERT_EQ(mgr.RegisterClient(c.client_id, true), ErrorCode::OK);

    Replica r = MakeMemoryReplica(c, 64);
    Replica* p = &r;
    auto opts = TrackedOpts(4, std::chrono::milliseconds(0));
    ASSERT_EQ(mgr.Start(TenantId("t"), "k_zero_stall",
                        std::span<Replica* const>(&p, 1), opts, Clock::now())
                  .result,
              Pushed::Result::kQueued);

    // Wait briefly so steady clock advances past last_progress_ns.
    const auto start = std::chrono::steady_clock::now();
    while (std::chrono::steady_clock::now() == start) {
        std::this_thread::yield();
    }

    // With stall_window == 0 (no stall gate) and objects (1) < owner_room (4),
    // AllFull() must return false.
    EXPECT_FALSE(mgr.AllFull(/*max_inflight=*/4, std::chrono::milliseconds(0)));
}

TEST_F(OffloadManagerTest, StartRejectsSameClientWhileDetachedTaskIsInFlight) {
    auto c1 = AddClient(UUID{42, 1}, "seg-det-dup-1", 0x630000000ULL);
    auto c2 = AddClient(UUID{42, 2}, "seg-det-dup-2", 0x640000000ULL);
    auto mgr = MakeManager(/*ordered=*/false, std::chrono::seconds(60),
                           /*queue_limit=*/16);
    ASSERT_EQ(mgr.RegisterClient(c1.client_id, true), ErrorCode::OK);
    ASSERT_EQ(mgr.RegisterClient(c2.client_id, true), ErrorCode::OK);

    Replica r1_gen1 = MakeMemoryReplica(c1, 64);
    Replica* p1_gen1 = &r1_gen1;
    auto opts = TrackedOpts(/*max_inflight=*/4);
    auto p1 =
        mgr.Start(TenantId("t"), "k_det",
                  std::span<Replica* const>(&p1_gen1, 1), opts, Clock::now());
    ASSERT_EQ(p1.result, Pushed::Result::kQueued);
    const uint64_t t1 = p1.token;
    ASSERT_NE(t1, 0u);

    // Deliver T1 to c1 so it becomes in-flight.
    auto hb1 = mgr.HandleHeartbeat(c1.client_id, true);
    ASSERT_TRUE(hb1.has_value());
    ASSERT_EQ(hb1->tasks.size(), 1u);
    ASSERT_EQ(hb1->tasks[0].token, std::optional<uint64_t>(t1));

    // Detach T1 into shard.detached_tasks.
    auto detached_holder = std::make_shared<int>(7);
    const bool detached = mgr.DetachOrCancel(
        TenantId("t"), "k_det", [](ReplicaID) { return true; },
        [&](ReplicaID) -> OffloadManager::DetachedSource {
            return detached_holder;
        });
    ASSERT_TRUE(detached);
    EXPECT_EQ(r1_gen1.get_refcnt(), 0u);
    EXPECT_EQ(detached_holder.use_count(), 2);

    // Re-Start on the same client c1 while T1 is still in-flight detached must
    // be rejected so c1 never holds two live tokens for the same key.
    Replica r1_gen2 = MakeMemoryReplica(c1, 64);
    Replica* p1_gen2 = &r1_gen2;
    auto dup =
        mgr.Start(TenantId("t"), "k_det",
                  std::span<Replica* const>(&p1_gen2, 1), opts, Clock::now());
    EXPECT_EQ(dup.result, Pushed::Result::kRejected);
    EXPECT_EQ(r1_gen2.get_refcnt(), 0u);
    EXPECT_TRUE(mgr.HandleHeartbeat(c1.client_id, true)->tasks.empty());

    // In best_effort_mirrors mode across [c1, c2], c1 is skipped while c2 is
    // still allowed to queue.
    Replica r2_gen2 = MakeMemoryReplica(c2, 64);
    Replica* both[2] = {&r1_gen2, &r2_gen2};
    auto wt_opts = UntrackedOpts(/*pending_limit=*/16);
    wt_opts.best_effort_mirrors = true;
    auto wt =
        mgr.Start(TenantId("t"), "k_det", std::span<Replica* const>(both, 2),
                  wt_opts, Clock::now());
    EXPECT_EQ(wt.result, Pushed::Result::kQueued);
    EXPECT_EQ(r1_gen2.get_refcnt(), 0u);
    EXPECT_EQ(r2_gen2.get_refcnt(), 1u);
    EXPECT_TRUE(mgr.TryCancelPending(TenantId("t"), "k_det"));
    EXPECT_EQ(r2_gen2.get_refcnt(), 0u);

    // Once c1 reports completion of T1, the detached entry is removed (without
    // matching any live object) and re-Start on c1 succeeds with a fresh token.
    auto ack = mgr.CompleteCopy(c1.client_id, TenantId("t"), "k_det", t1,
                                /*succeeded=*/true);
    EXPECT_FALSE(ack.matched);
    EXPECT_TRUE(ack.tracked_ended);
    ack.released_detached.reset();
    EXPECT_EQ(detached_holder.use_count(), 1);

    auto p2 =
        mgr.Start(TenantId("t"), "k_det",
                  std::span<Replica* const>(&p1_gen2, 1), opts, Clock::now());
    EXPECT_EQ(p2.result, Pushed::Result::kQueued);
    EXPECT_NE(p2.token, 0u);
    EXPECT_NE(p2.token, t1);
    auto hb2 = mgr.HandleHeartbeat(c1.client_id, true);
    ASSERT_TRUE(hb2.has_value());
    ASSERT_EQ(hb2->tasks.size(), 1u);
    EXPECT_EQ(hb2->tasks[0].token, std::optional<uint64_t>(p2.token));
}

}  // namespace
}  // namespace mooncake
