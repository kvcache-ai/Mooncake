#include "client_session_registry.h"

#include <chrono>
#include <future>
#include <optional>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "client_offboarding.h"
#include "client_session/client_session_registry_test_peer.h"
#include "metrics/registry.h"
#include "replica.h"

namespace mooncake::test {
namespace {

using namespace std::chrono_literals;
using State = ClientLivenessState;
using Observation = ClientLivenessObservation;
using Clock = ClientSessionRegistry::Clock;
const UUID kClient{1, 2};
const ClientLivenessRecord::TimePoint kInitial{};

// One deterministic expiry pass.
void Poll(ClientSessionRegistry& registry, Clock::time_point now) {
    ClientSessionRegistryTestPeer::ExpireSessions(registry, now);
}

// A heartbeat at an explicit time.
ClientStatus Ping(ClientSessionRegistry& registry, Clock::time_point now) {
    return ClientSessionRegistryTestPeer::Ping(registry, kClient, now);
}

ClientSessionRegistryTestPeer::Record Register(ClientSessionRegistry& registry,
                                               const UUID& id = kClient) {
    {
        auto registration = registry.BeginRegistration(id, kInitial);
        EXPECT_TRUE(registration);
        if (registration) {
            registration->Commit();
        }
    }
    return ClientSessionRegistryTestPeer::Find(registry, id);
}

TEST(ClientSessionExpiryTest, OnlyTerminalTransitionPublishesOnce) {
    ClientSessionRegistry registry(10s, 20s);
    auto record = Register(registry);
    Poll(registry, kInitial + 10s);
    EXPECT_EQ(record->state(), State::SUSPECTED);
    EXPECT_FALSE(registry.PopExpired());
    EXPECT_EQ(Ping(registry, kInitial + 11s), ClientStatus::NEED_REMOUNT);
    EXPECT_EQ(record->state(), State::ACTIVE);
    EXPECT_FALSE(registry.PopExpired());
    Poll(registry, kInitial + 21s);
    EXPECT_EQ(record->state(), State::SUSPECTED);
    EXPECT_FALSE(registry.PopExpired());
    Poll(registry, kInitial + 41s);

    auto retired = registry.PopExpired();
    ASSERT_TRUE(retired);
    EXPECT_EQ(retired->client_id, kClient);
    EXPECT_EQ(retired->incarnation, record);
    EXPECT_TRUE(registry.HasRetiredSession());
    EXPECT_FALSE(registry.TryAcquireRetainingSession(kClient));
    EXPECT_FALSE(registry.BeginRegistration(kClient));
    EXPECT_EQ(Ping(registry, kInitial + 42s), ClientStatus::NEED_REMOUNT);
    EXPECT_EQ(record->Observe(kInitial + 43s), Observation::REJECTED_OFFLINE);
    Poll(registry, kInitial + 100s);
    EXPECT_EQ(record->state(), State::OFFLINE);
    EXPECT_FALSE(registry.PopExpired());

    EXPECT_TRUE(registry.Remove(kClient, retired->incarnation));
    EXPECT_FALSE(registry.HasRetiredSession());
    auto replacement = Register(registry);
    EXPECT_NE(replacement, record);
    EXPECT_FALSE(registry.Remove(kClient, retired->incarnation));
    Poll(registry, kInitial + 110s);
    Poll(registry, kInitial + 130s);
    retired = registry.PopExpired();
    ASSERT_TRUE(retired);
    EXPECT_EQ(retired->incarnation, replacement);
    EXPECT_FALSE(registry.PopExpired());
}

TEST(ClientSessionExpiryTest, RefreshDefersRetirement) {
    ClientSessionRegistry registry(10s, 20s);
    auto record = Register(registry);
    EXPECT_EQ(Ping(registry, kInitial + 1s), ClientStatus::NEED_REMOUNT);
    Poll(registry, kInitial + 10s);
    EXPECT_EQ(record->state(), State::ACTIVE);
    Poll(registry, kInitial + 11s);
    EXPECT_EQ(record->state(), State::SUSPECTED);
    EXPECT_FALSE(registry.PopExpired());
    Poll(registry, kInitial + 31s);
    auto retired = registry.PopExpired();
    ASSERT_TRUE(retired);
    EXPECT_EQ(retired->incarnation, record);
}

TEST(ClientSessionExpiryTest, RequestStopKeepsFinalRetirementUntilDrained) {
    using WaitResult = ClientSessionRegistry::WaitResult;
    std::promise<void> entered, resume;
    auto release = resume.get_future();
    bool pause = false;
    ClientSessionRegistry registry(0s, 0s, [&] {
        if (!std::exchange(pause, false)) return true;
        entered.set_value();
        return release.wait_for(5s) == std::future_status::ready;
    });
    auto record = Register(registry);
    ASSERT_TRUE(record);
    Poll(registry, kInitial);
    ASSERT_EQ(State::SUSPECTED, record->state());

    pause = true;
    registry.Start();
    ASSERT_EQ(std::future_status::ready, entered.get_future().wait_for(5s));
    auto signal =
        std::async(std::launch::async, [&] { registry.RequestStop(); });
    EXPECT_EQ(std::future_status::ready, signal.wait_for(1s));
    EXPECT_EQ(WaitResult::TimedOut, registry.WaitForExpiredUntil(Clock::now()));
    resume.set_value();
    signal.get();
    registry.Stop();

    EXPECT_EQ(WaitResult::Ready, registry.WaitForExpiredUntil(Clock::now()));
    auto retired = registry.PopExpired();
    ASSERT_TRUE(retired);
    EXPECT_EQ(record, retired->incarnation);
    EXPECT_EQ(State::OFFLINE, record->state());
    EXPECT_EQ(WaitResult::Closed, registry.WaitForExpiredUntil(Clock::now()));
    EXPECT_TRUE(registry.Remove(kClient, record));
}

TEST(ClientSessionExpiryTest, StopDrainsAllRetirementsFromFinalPass) {
    using WaitResult = ClientSessionRegistry::WaitResult;
    constexpr size_t kSessions = 1025;
    bool pause_next_pass = false;
    std::promise<void> pass_entered;
    ClientSessionRegistry registry(0s, 0s, [&] {
        if (!std::exchange(pause_next_pass, false)) return true;
        pass_entered.set_value();
        // Publish after Stop begins, with no later pass to retry overflow.
        const bool stopping =
            ClientSessionRegistryTestPeer::WaitForExpiryStop(registry, 5s);
        EXPECT_TRUE(stopping);
        return stopping;
    });

    std::vector<ClientSessionSharedPtr> sessions;
    for (size_t i = 0; i < kSessions; ++i) {
        sessions.push_back(Register(registry, UUID{1, i}));
        ASSERT_TRUE(sessions.back());
    }
    Poll(registry, kInitial);
    for (const auto& session : sessions) {
        ASSERT_EQ(session->state(), State::SUSPECTED);
    }
    pause_next_pass = true;
    registry.Start();
    EXPECT_EQ(pass_entered.get_future().wait_for(5s),
              std::future_status::ready);
    registry.Stop();

    EXPECT_EQ(registry.WaitForExpired(), WaitResult::Ready);
    for (size_t i = 0; i < kSessions; ++i) {
        EXPECT_EQ(registry.WaitForExpiredUntil(Clock::now()),
                  WaitResult::Ready);
        auto retired = registry.PopExpired();
        ASSERT_TRUE(retired);
        ASSERT_LT(retired->client_id.second, sessions.size());
        EXPECT_EQ(retired->incarnation, sessions[retired->client_id.second]);
        EXPECT_EQ(retired->incarnation->state(), State::OFFLINE);
        EXPECT_TRUE(registry.Remove(retired->client_id, retired->incarnation));
    }
    EXPECT_FALSE(registry.PopExpired());
    EXPECT_FALSE(registry.HasRetiredSession());
    EXPECT_EQ(registry.WaitForExpiredUntil(Clock::now()), WaitResult::Closed);
}

TEST(ClientSessionExpiryTest, StopWakesEmptyRetirementWaiter) {
    using WaitResult = ClientSessionRegistry::WaitResult;
    ClientSessionRegistry registry;
    EXPECT_EQ(registry.WaitForExpiredUntil(Clock::now()), WaitResult::TimedOut);
    auto waiter = std::async(std::launch::async, [&] {
        return registry.WaitForExpiredUntil(Clock::now() + 5s);
    });
    std::stop_source stop;
    auto interrupted = std::async(std::launch::async, [&] {
        return registry.WaitForExpired(stop.get_token());
    });
    stop.request_stop();
    const auto status = interrupted.wait_for(5s);
    EXPECT_EQ(status, std::future_status::ready);
    registry.Stop();
    EXPECT_EQ(waiter.get(), WaitResult::Closed);
    if (status == std::future_status::ready) {
        EXPECT_EQ(interrupted.get(), WaitResult::TimedOut);
    }
    EXPECT_EQ(registry.WaitForExpired(), WaitResult::Closed);
}

TEST(ClientSessionExpiryTest, StartEnablesExpiryAndWaitReportsReady) {
    using WaitResult = ClientSessionRegistry::WaitResult;
    ClientSessionRegistry registry(0s, 0s);
    auto record = Register(registry);
    EXPECT_EQ(record->state(), State::ACTIVE);
    EXPECT_EQ(registry.WaitForExpiredUntil(Clock::now()), WaitResult::TimedOut);
    registry.Start();
    EXPECT_EQ(registry.WaitForExpiredUntil(Clock::now() + 5s),
              WaitResult::Ready);
    auto retired = registry.PopExpired();
    ASSERT_TRUE(retired);
    EXPECT_EQ(retired->incarnation, record);
    registry.Stop();
    EXPECT_TRUE(registry.HasRetiredSession());
    registry.Reset();
    EXPECT_FALSE(registry.HasRetiredSession());
}

TEST(ClientSessionExpiryTest, RetirementsAreDeliveredInPublicationOrder) {
    const UUID other{3, 4};
    ClientSessionRegistry registry(10s, 20s);
    auto first = Register(registry);
    auto second = Register(registry, other);
    ClientSessionRegistryTestPeer::Ping(registry, other, kInitial + 5s);
    Poll(registry, kInitial + 10s);
    Poll(registry, kInitial + 15s);
    Poll(registry, kInitial + 30s);
    Poll(registry, kInitial + 35s);
    registry.Stop();

    auto retired = registry.PopExpired();
    ASSERT_TRUE(retired);
    EXPECT_EQ(retired->incarnation, first);
    retired = registry.PopExpired();
    ASSERT_TRUE(retired);
    EXPECT_EQ(retired->incarnation, second);
    EXPECT_FALSE(registry.PopExpired());
}

TEST(ClientSessionExpiryTest, WorkerStopDropsRetirementsAwaitingDelivery) {
    ClientSessionRegistry registry(10s, 20s);
    ClientOffboardingWorker worker(registry, [](ClientOffboardingJob&) {
        ADD_FAILURE() << "Shutdown must be able to abandon pending cleanup";
        return true;
    });
    auto queue_depth_is = [](int depth) {
        return store::metrics::Registry::Default()
                   .SerializePrometheusText()
                   .find("\nmaster_client_offboarding_queue_depth " +
                         std::to_string(depth) + "\n") != std::string::npos;
    };

    Register(registry);
    Poll(registry, kInitial + 10s);
    Poll(registry, kInitial + 30s);
    EXPECT_TRUE(queue_depth_is(0));

    registry.Stop();
    worker.Stop();
    EXPECT_FALSE(registry.PopExpired());
    EXPECT_TRUE(queue_depth_is(0));
    EXPECT_TRUE(registry.HasRetiredSession());
}

TEST(ClientSessionExpiryTest, ResetClearsUndeliveredRetirement) {
    ClientSessionRegistry registry(10s, 20s);
    Register(registry);
    Poll(registry, kInitial + 10s);
    Poll(registry, kInitial + 30s);
    registry.Stop();
    ASSERT_EQ(registry.WaitForExpiredUntil(Clock::now()),
              ClientSessionRegistry::WaitResult::Ready);
    registry.Reset();
    EXPECT_FALSE(registry.HasRetiredSession());
    EXPECT_FALSE(registry.PopExpired());
    EXPECT_EQ(registry.WaitForExpiredUntil(Clock::now()),
              ClientSessionRegistry::WaitResult::Closed);
}

TEST(ClientSessionExpiryTest, OfflineDropsReadinessWithoutWaitingForDelivery) {
    ClientSessionRegistry registry(10s, 20s);
    auto record = Register(registry);
    {
        auto remount = registry.BeginRemount(kClient);
        remount->UpdateHostId("host-a");
        remount->Commit();
    }
    // Expire without delivering: the registry's own state for a terminal
    // incarnation must not depend on the consumer taking the retirement.
    ClientSessionRegistryTestPeer::ExpireSessions(registry, kInitial + 10s);
    EXPECT_EQ(registry.GetHostId(kClient), "host-a");
    ClientSessionRegistryTestPeer::ExpireSessions(registry, kInitial + 30s);
    ASSERT_EQ(record->state(), State::OFFLINE);
    EXPECT_TRUE(registry.GetHostId(kClient).empty());
    ASSERT_TRUE(registry.Remove(kClient, record));
    // The replacement starts without the old incarnation's readiness.
    {
        auto remount = registry.BeginRemount(kClient);
        EXPECT_TRUE(remount->NeedsRemount());
        remount->UpdateHostId("new-host");
        remount->Commit();
    }
    EXPECT_FALSE(registry.PopExpired());
    EXPECT_EQ(registry.GetHostId(kClient), "new-host");
    EXPECT_EQ(registry.Ping(kClient), ClientStatus::OK);
}

TEST(ClientSessionExpiryTest,
     SessionAdmissionDefersExpiryWithoutBlockingHeartbeat) {
    const auto check = [](auto acquire) {
        ClientSessionRegistry registry(10s, 20s);
        auto record = Register(registry);
        const UUID other{3, 4};
        auto other_record = Register(registry, other);
        {
            auto remount = registry.BeginRemount(kClient);
            remount->Commit();
        }
        {
            auto guard = acquire(registry);
            ASSERT_TRUE(guard);
            auto moved = std::move(*guard);
            guard.reset();
            // A long admitted operation must not stall monitoring other
            // clients, nor prevent its own heartbeat from completing.
            std::async(std::launch::async, [&] {
                Poll(registry, kInitial + 10s);
            }).get();
            EXPECT_EQ(moved.Session()->state(), State::ACTIVE);
            EXPECT_EQ(other_record->state(), State::SUSPECTED);
            auto ping = std::async(std::launch::async,
                                   [&] { return registry.Ping(kClient); });
            const auto status = ping.wait_for(1s);
            EXPECT_EQ(status, std::future_status::ready);
            // Release admission before joining even on failure.
            std::optional<ClientSessionRegistry::SessionGuard> held(
                std::move(moved));
            held.reset();
            EXPECT_EQ(ping.get(), ClientStatus::OK);
        }
        const auto now = Clock::now();
        Poll(registry, now + 10s);
        EXPECT_EQ(record->state(), State::SUSPECTED);
        Poll(registry, now + 30s);
        EXPECT_EQ(record->state(), State::OFFLINE);
    };
    check([](auto& registry) {
        return registry.TryAcquireServingSession(kClient);
    });
    check([](auto& registry) {
        return registry.TryAcquireRetainingSession(kClient);
    });
}

TEST(ClientSessionExpiryTest, RemountOnlySerializesItsOwnIncarnation) {
    ClientSessionRegistry registry(10s, 20s);
    auto record = Register(registry);
    const UUID other{3, 4};
    auto other_record = Register(registry, other);
    std::future<bool> same;
    std::future<bool> different;
    {
        auto remount = registry.BeginRemount(kClient);
        ASSERT_TRUE(remount);
        same = std::async(std::launch::async, [&] {
            return registry.BeginRemount(kClient).has_value();
        });
        different = std::async(std::launch::async, [&] {
            return registry.BeginRemount(other).has_value();
        });
        EXPECT_EQ(same.wait_for(20ms), std::future_status::timeout);
        EXPECT_EQ(different.wait_for(1s), std::future_status::ready);
        // A held remount must neither expire nor stop monitoring other owners.
        std::async(std::launch::async, [&] {
            Poll(registry, kInitial + 10s);
        }).get();
        EXPECT_EQ(record->state(), State::ACTIVE);
        EXPECT_EQ(other_record->state(), State::SUSPECTED);
        std::async(std::launch::async, [&] {
            Poll(registry, kInitial + 30s);
        }).get();
        EXPECT_EQ(record->state(), State::ACTIVE);
        EXPECT_EQ(other_record->state(), State::OFFLINE);
        auto retired = registry.PopExpired();
        ASSERT_TRUE(retired);
        EXPECT_EQ(retired->incarnation, other_record);
        EXPECT_FALSE(registry.PopExpired());
    }
    EXPECT_TRUE(same.get());
    EXPECT_TRUE(different.get());
}

TEST(ClientSessionExpiryTest, ExpiryQueuesBehindPersistentlyAdmittedSlots) {
    ClientSessionRegistry registry(10s, 20s);
    auto record = Register(registry);
    auto guard = registry.TryAcquireRetainingSession(kClient);
    ASSERT_TRUE(guard);
    // A busy slot is skipped for a few passes, so a short operation never
    // pays for a transition it happens to overlap.
    for (int pass = 0; pass < 3; ++pass) {
        Poll(registry, kInitial + 10s);
        ASSERT_EQ(record->state(), State::ACTIVE);
    }
    // Once overdue past the grace passes, the scanner closes this client's
    // admission turnstile and returns immediately without blocking on guard.
    auto drain_poll =
        std::async(std::launch::async, [&] { Poll(registry, kInitial + 10s); });
    ASSERT_EQ(drain_poll.wait_for(1s), std::future_status::ready);
    drain_poll.get();
    EXPECT_EQ(record->state(), State::ACTIVE);
    // New admissions wait behind the closed turnstile, so a steady stream of
    // them cannot keep the slot busy indefinitely.
    auto admitted = std::async(std::launch::async, [&] {
        return registry.TryAcquireRetainingSession(kClient).has_value();
    });
    EXPECT_EQ(admitted.wait_for(50ms), std::future_status::timeout);
    guard.reset();
    Poll(registry, kInitial + 10s);
    EXPECT_EQ(record->state(), State::SUSPECTED);
    ASSERT_EQ(admitted.wait_for(1s), std::future_status::ready);
    EXPECT_TRUE(admitted.get());
}

TEST(ClientSessionExpiryTest,
     BusySlotDoesNotStallOtherClientExpiryOrRestoreAndHeartbeatCancelsDrain) {
    ClientSessionRegistry registry(10s, 20s);
    auto busy_record = Register(registry, kClient);
    const UUID other{3, 4};
    auto other_record = Register(registry, other);

    auto guard = registry.TryAcquireServingSession(kClient);
    ASSERT_TRUE(guard);

    // Client A stays persistently busy for 5 overdue passes and enters drain
    // mode, yet every scan returns without blocking and Client B still suspects
    // and expires independently.
    for (int pass = 0; pass < 5; ++pass) {
        auto poll = std::async(std::launch::async,
                               [&] { Poll(registry, kInitial + 10s); });
        ASSERT_EQ(poll.wait_for(1s), std::future_status::ready);
        poll.get();
        EXPECT_EQ(busy_record->state(), State::ACTIVE);
    }
    EXPECT_EQ(other_record->state(), State::SUSPECTED);

    auto offline_poll =
        std::async(std::launch::async, [&] { Poll(registry, kInitial + 30s); });
    ASSERT_EQ(offline_poll.wait_for(1s), std::future_status::ready);
    offline_poll.get();
    EXPECT_EQ(busy_record->state(), State::ACTIVE);
    EXPECT_EQ(other_record->state(), State::OFFLINE);

    // BeginRestore must not be stalled behind a busy draining slot.
    auto restored = std::async(std::launch::async, [&] {
        auto restore = registry.BeginRestore();
        restore.Commit();
    });
    ASSERT_EQ(restored.wait_for(1s), std::future_status::ready);
    restored.get();

    // New admissions on Client A are parked behind the closed drain gate until
    // a heartbeat cancels the drain — even before guard releases.
    auto waiting_admission = std::async(std::launch::async, [&] {
        return registry.TryAcquireServingSession(kClient).has_value();
    });
    EXPECT_EQ(waiting_admission.wait_for(50ms), std::future_status::timeout);

    EXPECT_EQ(Ping(registry, kInitial + 31s), ClientStatus::NEED_REMOUNT);
    ASSERT_EQ(waiting_admission.wait_for(1s), std::future_status::ready);
    EXPECT_TRUE(waiting_admission.get());

    guard.reset();
}

TEST(ClientSessionExpiryTest, RestoreDefersExpiryWithoutHoldingRegistry) {
    ClientSessionRegistry registry(10s, 20s);
    auto record = Register(registry);
    std::future<ClientStatus> heartbeat;
    {
        auto restore = registry.BeginRestore();
        std::async(std::launch::async, [&] {
            Poll(registry, kInitial + 10s);
        }).get();
        EXPECT_EQ(record->state(), State::ACTIVE);
        heartbeat = std::async(std::launch::async,
                               [&] { return Ping(registry, kInitial + 5s); });
        EXPECT_EQ(heartbeat.wait_for(1s), std::future_status::ready);
        restore.Commit();
    }
    EXPECT_EQ(heartbeat.get(), ClientStatus::NEED_REMOUNT);
    Poll(registry, kInitial + 15s);
    EXPECT_EQ(record->state(), State::SUSPECTED);
}

TEST(ClientSessionExpiryTest, ResetDefersExpiryWhileHeartbeatContinues) {
    ClientSessionRegistry registry(10s, 20s);
    auto record = Register(registry);
    auto guard = registry.TryAcquireRetainingSession(kClient);
    ASSERT_TRUE(guard);
    auto reset = std::async(std::launch::async, [&] { registry.Reset(); });
    const auto deadline = Clock::now() + 5s;
    while (!ClientSessionRegistryTestPeer::LifecycleWriteHeld(registry) &&
           Clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_TRUE(ClientSessionRegistryTestPeer::LifecycleWriteHeld(registry));

    auto heartbeat = std::async(std::launch::async,
                                [&] { return Ping(registry, kInitial + 1s); });
    EXPECT_EQ(heartbeat.wait_for(1s), std::future_status::ready);
    auto expiry =
        std::async(std::launch::async, [&] { Poll(registry, kInitial + 11s); });
    EXPECT_EQ(expiry.wait_for(1s), std::future_status::ready);
    EXPECT_EQ(record->state(), State::ACTIVE);
    EXPECT_FALSE(registry.PopExpired());

    guard.reset();
    EXPECT_EQ(heartbeat.get(), ClientStatus::NEED_REMOUNT);
    expiry.get();
    reset.get();
    EXPECT_FALSE(ClientSessionRegistryTestPeer::Find(registry, kClient));
}

TEST(ClientSessionExpiryTest, LocalDiskCleanupUsesBoundSessionState) {
    ClientSessionRegistry registry(10s, 20s);
    auto record = Register(registry);
    Replica replica(kClient, 1024, "disk-endpoint", ReplicaStatus::COMPLETE,
                    record);
    EXPECT_FALSE(replica.has_stale_local_disk_client());
    Poll(registry, kInitial + 10s);
    ASSERT_EQ(record->state(), State::SUSPECTED);
    EXPECT_FALSE(replica.has_stale_local_disk_client());
    Poll(registry, kInitial + 30s);
    ASSERT_EQ(record->state(), State::OFFLINE);
    EXPECT_TRUE(replica.has_stale_local_disk_client());
}

TEST(ClientSessionExpiryTest,
     HealthyAdmittedSessionNeverQueuesExpiryOrBlocksAdmission) {
    ClientSessionRegistry registry(10s, 20s);
    auto record = Register(registry);
    auto guard = registry.TryAcquireServingSession(kClient);
    ASSERT_TRUE(guard);

    // Unexpired slots skip admission_gate/operation_mutex completely, so a
    // healthy busy client never hits kBusyExpiryPassesBeforeWaiting.
    for (int pass = 0; pass < 5; ++pass) {
        auto poll = std::async(std::launch::async,
                               [&] { Poll(registry, kInitial + 5s); });
        ASSERT_EQ(poll.wait_for(1s), std::future_status::ready);
        poll.get();
        EXPECT_EQ(record->state(), State::ACTIVE);
        auto concurrent = std::async(std::launch::async, [&] {
            return registry.TryAcquireServingSession(kClient).has_value();
        });
        ASSERT_EQ(concurrent.wait_for(1s), std::future_status::ready);
        EXPECT_TRUE(concurrent.get());
    }

    // Two overdue skips followed by a heartbeat must reset the busy streak.
    for (int pass = 0; pass < 2; ++pass) {
        Poll(registry, kInitial + 10s);
        ASSERT_EQ(record->state(), State::ACTIVE);
    }
    EXPECT_EQ(Ping(registry, kInitial + 11s), ClientStatus::NEED_REMOUNT);
    Poll(registry, kInitial + 15s);
    // Single overdue pass after the reset still uses try_lock and skips.
    auto skipped =
        std::async(std::launch::async, [&] { Poll(registry, kInitial + 21s); });
    ASSERT_EQ(skipped.wait_for(1s), std::future_status::ready);
    skipped.get();
    EXPECT_EQ(record->state(), State::ACTIVE);
}

}  // namespace
}  // namespace mooncake::test
