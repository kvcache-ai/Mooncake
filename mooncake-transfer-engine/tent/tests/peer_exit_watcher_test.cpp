// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "tent/runtime/peer_exit_watcher.h"
#include "tent/runtime/ipc_exporter_watches.h"

#include <gtest/gtest.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <future>
#include <limits>
#include <map>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace mooncake {
namespace tent {

class PeerExitWatcherTestPeer {
   public:
    static std::weak_ptr<void> weakState(const PeerExitWatcher& watcher) {
        return watcher.state_;
    }
};

namespace {

using namespace std::chrono_literals;
using SubscriptionId = PeerExitWatcher::SubscriptionId;
constexpr auto kInvalid = PeerExitWatcher::kInvalidSubscription;
constexpr auto kTimeout = 5s;

class ChildProcess {
   public:
    ChildProcess() {
        int pipe_fds[2];
        if (pipe(pipe_fds) != 0) return;
        pid_ = fork();
        if (pid_ == 0) {
            close(pipe_fds[1]);
            char byte;
            ssize_t result;
            do {
                result = read(pipe_fds[0], &byte, sizeof(byte));
            } while (result < 0 && errno == EINTR);
            _exit(result == 0 ? 0 : 1);
        }
        close(pipe_fds[0]);
        if (pid_ > 0) {
            write_fd_ = pipe_fds[1];
        } else {
            close(pipe_fds[1]);
        }
    }

    ~ChildProcess() {
        exit();
        if (pid_ > 0) reap();
    }

    pid_t pid() const { return pid_; }

    void exit() {
        if (write_fd_ < 0) return;
        close(write_fd_);
        write_fd_ = -1;
    }

    bool waitForExit() const {
        const auto deadline = std::chrono::steady_clock::now() + kTimeout;
        do {
            siginfo_t info{};
            if (waitid(P_PID, pid_, &info, WEXITED | WNOHANG | WNOWAIT) == 0) {
                if (info.si_pid == pid_) return true;
            } else if (errno != EINTR) {
                return false;
            }
            std::this_thread::yield();
        } while (std::chrono::steady_clock::now() < deadline);
        return false;
    }

    bool reap() {
        int status;
        pid_t result;
        do {
            result = waitpid(pid_, &status, 0);
        } while (result < 0 && errno == EINTR);
        if (result != pid_) return false;
        pid_ = -1;
        return WIFEXITED(status) && WEXITSTATUS(status) == 0;
    }

   private:
    pid_t pid_ = -1;
    int write_fd_ = -1;
};

// Release the worker on both success and an early fatal assertion.
class ReleaseCallback {
   public:
    explicit ReleaseCallback(std::promise<void>& proceed) : proceed_(proceed) {}
    ~ReleaseCallback() { release(); }

    void release() {
        if (!released_) {
            proceed_.set_value();
            released_ = true;
        }
    }

   private:
    std::promise<void>& proceed_;
    bool released_ = false;
};

TEST(PeerExitWatcherTest, IdentityHelpers) {
    const auto ns = readCurrentPidNamespace();
    EXPECT_FALSE(ns.empty());

    pid_t pid = 0;
    EXPECT_TRUE(parsePositivePid("1", pid));
    EXPECT_EQ(pid, 1);
    EXPECT_TRUE(parsePositivePid(std::to_string(getpid()), pid));
    EXPECT_EQ(pid, getpid());
    const std::string overflow =
        std::to_string(std::numeric_limits<pid_t>::max()) + "0";
    for (std::string_view invalid :
         {"", "0", "-1", "12abc", " 12", "+12", "12 "}) {
        EXPECT_FALSE(parsePositivePid(invalid, pid)) << invalid;
    }
    EXPECT_FALSE(parsePositivePid(overflow, pid));

    EXPECT_FALSE(isSamePidNamespace("", ns));
    EXPECT_FALSE(isSamePidNamespace(ns, ""));
    EXPECT_FALSE(isSamePidNamespace("", ""));
    EXPECT_FALSE(isSamePidNamespace("pid:[1]", "pid:[2]"));
    EXPECT_TRUE(isSamePidNamespace(ns, ns));
}

TEST(PeerExitWatcherTest, SelfAndNonPositivePidDoNotStartWatcher) {
    PeerExitWatcher watcher;
    for (pid_t pid : {0, -1, getpid()}) {
        SubscriptionId id = 1;
        EXPECT_TRUE(watcher.watch(pid, [](pid_t) { ADD_FAILURE(); }, &id));
        EXPECT_EQ(id, kInvalid);
        EXPECT_FALSE(watcher.isRunning());
        EXPECT_EQ(watcher.watchedPidCount(), 0);
        EXPECT_EQ(watcher.subscriptionCount(), 0);
    }
    SubscriptionId id = 1;
    EXPECT_FALSE(watcher.watch(getpid(), {}, &id));
    EXPECT_EQ(id, kInvalid);
}

TEST(PeerExitWatcherTest, NotifiesOnChildExitAndReusesSinglePidfd) {
    ChildProcess child;
    ASSERT_GT(child.pid(), 0);
    std::promise<pid_t> first;
    std::promise<pid_t> second;
    auto first_exit = first.get_future();
    auto second_exit = second.get_future();
    PeerExitWatcher watcher;
    SubscriptionId first_id, second_id;
    ASSERT_TRUE(watcher.watch(
        child.pid(), [&](pid_t pid) { first.set_value(pid); }, &first_id));
    if (first_id == kInvalid) GTEST_SKIP() << "pidfd is unavailable";
    ASSERT_TRUE(watcher.watch(
        child.pid(), [&](pid_t pid) { second.set_value(pid); }, &second_id));
    EXPECT_NE(second_id, kInvalid);
    EXPECT_NE(first_id, second_id);
    EXPECT_TRUE(watcher.isRunning());
    EXPECT_EQ(watcher.watchedPidCount(), 1);
    EXPECT_EQ(watcher.subscriptionCount(), 2);

    child.exit();
    ASSERT_EQ(first_exit.wait_for(kTimeout), std::future_status::ready);
    ASSERT_EQ(second_exit.wait_for(kTimeout), std::future_status::ready);
    EXPECT_EQ(first_exit.get(), child.pid());
    EXPECT_EQ(second_exit.get(), child.pid());
    EXPECT_EQ(watcher.watchedPidCount(), 0);
    EXPECT_EQ(watcher.subscriptionCount(), 0);
    EXPECT_TRUE(child.reap());
}

TEST(PeerExitWatcherTest, ConcurrentResubscriptionKeepsOnlyTheLastWatch) {
    ChildProcess child;
    ASSERT_GT(child.pid(), 0);
    std::promise<pid_t> exited;
    PeerExitWatcher watcher;
    SubscriptionId id;
    ASSERT_TRUE(watcher.watch(child.pid(), [](pid_t) { ADD_FAILURE(); }, &id));
    if (id == kInvalid) GTEST_SKIP() << "pidfd is unavailable";
    watcher.unwatch(id);
    auto churn = [&] {
        for (int i = 0; i < 64; ++i) {
            SubscriptionId id;
            ASSERT_TRUE(
                watcher.watch(child.pid(), [](pid_t) { ADD_FAILURE(); }, &id));
            ASSERT_NE(id, kInvalid);
            watcher.unwatch(id);
        }
    };
    auto other = std::async(std::launch::async, churn);
    churn();
    other.get();
    EXPECT_EQ(watcher.watchedPidCount(), 0);
    EXPECT_EQ(watcher.subscriptionCount(), 0);
    ASSERT_TRUE(watcher.watch(
        child.pid(), [&](pid_t pid) { exited.set_value(pid); }, &id));
    ASSERT_NE(id, kInvalid);
    child.exit();
    auto result = exited.get_future();
    ASSERT_EQ(result.wait_for(kTimeout), std::future_status::ready);
    EXPECT_EQ(result.get(), child.pid());
}

TEST(PeerExitWatcherTest, RejectsExitedAndZombieProcess) {
    ChildProcess child;
    const pid_t pid = child.pid();
    ASSERT_GT(pid, 0);
    child.exit();
    ASSERT_TRUE(child.waitForExit());

    PeerExitWatcher watcher;
    SubscriptionId id = 1;
    const auto unexpected_exit = [](pid_t) { ADD_FAILURE(); };
    const bool result = watcher.watch(pid, unexpected_exit, &id);
    if (result && id == kInvalid) GTEST_SKIP() << "pidfd is unavailable";
    EXPECT_FALSE(result);
    EXPECT_EQ(id, kInvalid);
    ASSERT_TRUE(child.reap());
    id = 1;
    EXPECT_FALSE(watcher.watch(pid, unexpected_exit, &id));
    EXPECT_EQ(id, kInvalid);
    EXPECT_FALSE(watcher.isRunning());
}

TEST(PeerExitWatcherTest, UnwatchDropsRefcountAndPreservesSiblingSubscription) {
    ChildProcess child;
    ASSERT_GT(child.pid(), 0);
    std::promise<pid_t> exited;
    auto child_exit = exited.get_future();
    PeerExitWatcher watcher;
    const auto unexpected_exit = [](pid_t) { ADD_FAILURE(); };
    SubscriptionId first_id, second_id;

    ASSERT_TRUE(watcher.watch(child.pid(), unexpected_exit, &first_id,
                              unexpected_exit));
    if (first_id == kInvalid) GTEST_SKIP() << "pidfd is unavailable";
    watcher.unwatch(first_id);
    EXPECT_EQ(watcher.watchedPidCount(), 0);
    EXPECT_EQ(watcher.subscriptionCount(), 0);

    ASSERT_TRUE(watcher.watch(child.pid(), unexpected_exit, &first_id));
    ASSERT_NE(first_id, kInvalid);
    ASSERT_TRUE(watcher.watch(
        child.pid(), [&](pid_t pid) { exited.set_value(pid); }, &second_id));
    ASSERT_NE(second_id, kInvalid);
    watcher.unwatch(first_id);
    EXPECT_EQ(watcher.watchedPidCount(), 1);
    EXPECT_EQ(watcher.subscriptionCount(), 1);

    child.exit();
    ASSERT_EQ(child_exit.wait_for(kTimeout), std::future_status::ready);
    EXPECT_EQ(child_exit.get(), child.pid());
    EXPECT_TRUE(child.reap());
}

TEST(PeerExitWatcherTest,
     UnwatchBlocksUntilInFlightCallbackCompletesAndAllowsReentrantUnwatch) {
    ChildProcess other_child;
    ChildProcess child;
    ASSERT_GT(child.pid(), 0);
    ASSERT_GT(other_child.pid(), 0);
    std::promise<void> entered;
    std::promise<void> proceed;
    auto callback_entered = entered.get_future();
    auto callback_gate = proceed.get_future();
    std::atomic<bool> finished{false};
    SubscriptionId inflight_id, other_id, live_id, pending_id;
    auto resource = std::make_shared<int>(0);
    std::weak_ptr<int> pending_resource = resource;
    PeerExitWatcher watcher;
    ReleaseCallback release(proceed);
    const auto unexpected_exit = [](pid_t) { ADD_FAILURE(); };

    ASSERT_TRUE(watcher.watch(
        child.pid(),
        [&](pid_t) {
            watcher.unwatch(inflight_id);
            watcher.unwatch(other_id);
            entered.set_value();
            callback_gate.wait();
            finished = true;
        },
        &inflight_id));
    if (inflight_id == kInvalid) GTEST_SKIP() << "pidfd is unavailable";
    ASSERT_TRUE(watcher.watch(child.pid(), unexpected_exit, &other_id));
    ASSERT_NE(other_id, kInvalid);
    ASSERT_TRUE(watcher.watch(
        child.pid(), [resource](pid_t) { ADD_FAILURE(); }, &pending_id));
    resource.reset();
    ASSERT_TRUE(watcher.watch(other_child.pid(), [](pid_t) {}, &live_id));
    ASSERT_NE(live_id, kInvalid);

    child.exit();
    ASSERT_EQ(callback_entered.wait_for(kTimeout), std::future_status::ready);
    watcher.unwatch(pending_id);
    EXPECT_TRUE(pending_resource.expired());
    // The worker is held in the first callback while a still-registered PID
    // exits, so watch() must check the existing pidfd itself.
    other_child.exit();
    ASSERT_TRUE(other_child.waitForExit());
    SubscriptionId rejected_id = 1;
    EXPECT_FALSE(
        watcher.watch(other_child.pid(), unexpected_exit, &rejected_id));
    EXPECT_EQ(rejected_id, kInvalid);

    std::promise<void> started;
    auto unwatch_started = started.get_future();
    auto unwatch_done = std::async(std::launch::async, [&] {
        started.set_value();
        watcher.unwatch(inflight_id);
        return finished.load();
    });
    EXPECT_EQ(unwatch_started.wait_for(kTimeout), std::future_status::ready);
    EXPECT_EQ(unwatch_done.wait_for(50ms), std::future_status::timeout);
    release.release();
    EXPECT_EQ(unwatch_done.wait_for(kTimeout), std::future_status::ready);
    EXPECT_TRUE(unwatch_done.get());
    EXPECT_TRUE(child.reap());
    EXPECT_TRUE(other_child.reap());
}

TEST(PeerExitWatcherTest,
     ShutdownWakesAndJoinsWithLiveChildAndRejectsLaterWatch) {
    ChildProcess child;
    ASSERT_GT(child.pid(), 0);
    PeerExitWatcher watcher;
    SubscriptionId id;
    const auto unexpected_exit = [](pid_t) { ADD_FAILURE(); };
    ASSERT_TRUE(
        watcher.watch(child.pid(), unexpected_exit, &id, unexpected_exit));
    if (id == kInvalid) GTEST_SKIP() << "pidfd is unavailable";

    const auto started = std::chrono::steady_clock::now();
    watcher.shutdown();
    EXPECT_LT(std::chrono::steady_clock::now() - started, kTimeout);
    EXPECT_FALSE(watcher.isRunning());
    EXPECT_EQ(watcher.watchedPidCount(), 0);
    EXPECT_EQ(watcher.subscriptionCount(), 0);
    EXPECT_FALSE(watcher.watch(child.pid(), unexpected_exit, &id));
    EXPECT_EQ(id, kInvalid);
    EXPECT_FALSE(watcher.watch(getpid(), unexpected_exit));
    watcher.shutdown();
}

TEST(PeerExitWatcherTest, CallbackCanShutdownWhileAnotherThreadJoins) {
    ChildProcess child;
    ASSERT_GT(child.pid(), 0);
    std::promise<void> entered;
    std::promise<void> proceed;
    auto callback_entered = entered.get_future();
    auto callback_gate = proceed.get_future();
    PeerExitWatcher watcher;
    ReleaseCallback release(proceed);
    SubscriptionId first_id, second_id;
    ASSERT_TRUE(watcher.watch(
        child.pid(),
        [&](pid_t) {
            entered.set_value();
            callback_gate.wait();
            watcher.shutdown();
        },
        &first_id));
    if (first_id == kInvalid) GTEST_SKIP() << "pidfd is unavailable";
    ASSERT_TRUE(
        watcher.watch(child.pid(), [](pid_t) { ADD_FAILURE(); }, &second_id));
    ASSERT_NE(second_id, kInvalid);

    child.exit();
    ASSERT_EQ(callback_entered.wait_for(kTimeout), std::future_status::ready);
    auto first = std::async(std::launch::async, [&] { watcher.shutdown(); });
    const auto deadline = std::chrono::steady_clock::now() + kTimeout;
    while (watcher.isRunning() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(watcher.isRunning());
    auto second = std::async(std::launch::async, [&] { watcher.shutdown(); });
    EXPECT_EQ(second.wait_for(50ms), std::future_status::timeout);
    release.release();
    EXPECT_EQ(first.wait_for(kTimeout), std::future_status::ready);
    EXPECT_EQ(second.wait_for(kTimeout), std::future_status::ready);
    EXPECT_TRUE(child.reap());
}

class ScopedFdLimit {
   public:
    bool lower(rlim_t limit) {
        if (getrlimit(RLIMIT_NOFILE, &original_) != 0) return false;
        const rlimit reduced{limit, original_.rlim_max};
        return setrlimit(RLIMIT_NOFILE, &reduced) == 0;
    }
    ~ScopedFdLimit() {
        if (original_.rlim_max) {
            EXPECT_EQ(setrlimit(RLIMIT_NOFILE, &original_), 0);
        }
    }

   private:
    rlimit original_{};
};

TEST(PeerExitWatcherTest, DescriptorExhaustionLeavesLivePeerUnmonitored) {
    ChildProcess child;
    ASSERT_GT(child.pid(), 0);
    PeerExitWatcher watcher;
    SubscriptionId id = 1;
    {
        ScopedFdLimit limit;
        ASSERT_TRUE(limit.lower(0));
        EXPECT_TRUE(
            watcher.watch(child.pid(), [](pid_t) { ADD_FAILURE(); }, &id));
    }
    EXPECT_EQ(id, kInvalid);
    EXPECT_FALSE(watcher.isRunning());
    EXPECT_EQ(watcher.watchedPidCount(), 0);
    EXPECT_EQ(watcher.subscriptionCount(), 0);
    ASSERT_TRUE(watcher.watch(child.pid(), [](pid_t) { ADD_FAILURE(); }, &id));
    if (id == kInvalid) GTEST_SKIP() << "pidfd is unavailable";
    watcher.unwatch(id);
}

TEST(PeerExitWatcherTest, CallbackReleasingLastOwnerDoesNotTerminate) {
    ChildProcess child;
    ASSERT_GT(child.pid(), 0);
    auto watcher = std::make_shared<PeerExitWatcher>();
    const std::weak_ptr<PeerExitWatcher> weak_watcher = watcher;
    const auto weak_state = PeerExitWatcherTestPeer::weakState(*watcher);
    auto finished = std::make_shared<std::promise<pid_t>>();
    auto callback_finished = finished->get_future();
    SubscriptionId id;
    ASSERT_TRUE(watcher->watch(
        child.pid(),
        [owner = watcher, finished](pid_t pid) {
            EXPECT_TRUE(owner->isRunning());
            finished->set_value(pid);
        },
        &id));
    if (id == kInvalid) GTEST_SKIP() << "pidfd is unavailable";
    watcher.reset();
    ASSERT_FALSE(weak_watcher.expired());

    child.exit();
    ASSERT_EQ(callback_finished.wait_for(kTimeout), std::future_status::ready);
    EXPECT_EQ(callback_finished.get(), child.pid());
    // Wait for the detached worker to finish cleanup and release its State.
    const auto deadline = std::chrono::steady_clock::now() + kTimeout;
    while (!weak_state.expired() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_TRUE(weak_state.expired());
    EXPECT_TRUE(weak_watcher.expired());
    EXPECT_TRUE(child.reap());
}

TEST(PeerExitWatcherTest, MonitorLostNotifiesActiveWatchersWithoutClosingLive) {
    ChildProcess live;
    ChildProcess trigger;
    ASSERT_GT(live.pid(), 0);
    ASSERT_GT(trigger.pid(), 0);
    std::promise<void> entered, proceed;
    auto gate = proceed.get_future();
    std::promise<pid_t> first, second;
    auto first_lost = first.get_future();
    auto second_lost = second.get_future();
    PeerExitWatcher watcher;
    ReleaseCallback release(proceed);
    SubscriptionId id;
    ASSERT_TRUE(watcher.watch(
        trigger.pid(),
        [&](pid_t) {
            entered.set_value();
            gate.wait();
        },
        &id));
    if (id == kInvalid) GTEST_SKIP() << "pidfd is unavailable";
    auto unexpected_exit = [](pid_t) { ADD_FAILURE(); };
    ASSERT_TRUE(watcher.watch(live.pid(), unexpected_exit, &id, [&](pid_t pid) {
        EXPECT_FALSE(watcher.isRunning());
        SubscriptionId retry = 1;
        EXPECT_TRUE(watcher.watch(pid, [](pid_t) { ADD_FAILURE(); }, &retry));
        EXPECT_EQ(retry, kInvalid);
        first.set_value(pid);
    }));
    ASSERT_NE(id, kInvalid);
    ASSERT_TRUE(watcher.watch(live.pid(), unexpected_exit, &id,
                              [&](pid_t pid) { second.set_value(pid); }));
    ASSERT_NE(id, kInvalid);
    trigger.exit();
    ASSERT_EQ(entered.get_future().wait_for(kTimeout),
              std::future_status::ready);
    {
        // Linux poll rejects nfds > RLIMIT_NOFILE, even for already-open fds.
        ScopedFdLimit limit;
        ASSERT_TRUE(limit.lower(0));
        EXPECT_TRUE(watcher.watch(live.pid(), unexpected_exit, &id));
        EXPECT_EQ(id, kInvalid);
        release.release();
        ASSERT_EQ(first_lost.wait_for(kTimeout), std::future_status::ready);
        ASSERT_EQ(second_lost.wait_for(kTimeout), std::future_status::ready);
    }
    EXPECT_EQ(first_lost.get(), live.pid());
    EXPECT_EQ(second_lost.get(), live.pid());
    EXPECT_FALSE(watcher.isRunning());
    id = 1;
    EXPECT_TRUE(watcher.watch(live.pid(), unexpected_exit, &id));
    EXPECT_EQ(id, kInvalid);
    watcher.shutdown();
    EXPECT_FALSE(watcher.watch(live.pid(), unexpected_exit));
}

struct HostImport {
    pid_t pid;
    std::shared_ptr<void> mapping;
};

struct HostSegment {
    std::vector<HostImport> entries;
};
using HostImports = std::map<int, HostSegment>;

TEST(IpcExporterWatchesTest, ReusesWatchUntilExitCallbackRuns) {
    ChildProcess exporter;
    ChildProcess trigger;
    ASSERT_GT(exporter.pid(), 0);
    ASSERT_GT(trigger.pid(), 0);
    std::promise<void> entered, proceed;
    auto gate = proceed.get_future();
    std::mutex mutex;
    HostImports imports;
    IpcExporterWatches registry(mutex);
    auto watcher = std::make_shared<PeerExitWatcher>();
    registry.setWatcher(watcher);
    ReleaseCallback release(proceed);
    SubscriptionId id;
    ASSERT_TRUE(watcher->watch(
        trigger.pid(),
        [&](pid_t) {
            entered.set_value();
            gate.wait();
        },
        &id));
    if (!id) GTEST_SKIP() << "pidfd is unavailable";
    {
        std::lock_guard lock(mutex);
        ASSERT_TRUE(registry.watchLocked(exporter.pid(), imports));
        ASSERT_EQ(registry.size(), 1u);
    }
    trigger.exit();
    ASSERT_EQ(entered.get_future().wait_for(kTimeout),
              std::future_status::ready);
    exporter.exit();
    EXPECT_TRUE(exporter.waitForExit());
    {
        std::lock_guard lock(mutex);
        EXPECT_TRUE(registry.watchLocked(exporter.pid(), imports));
        EXPECT_EQ(registry.size(), 1u);
    }
    release.release();
    ASSERT_TRUE(exporter.reap());
    const auto deadline = std::chrono::steady_clock::now() + kTimeout;
    while (std::chrono::steady_clock::now() < deadline) {
        {
            std::lock_guard lock(mutex);
            if (!registry.size()) return;
        }
        std::this_thread::sleep_for(1ms);
    }
    FAIL() << "Exit callback did not retire the subscription";
}

TEST(IpcExporterWatchesTest, DetachingSubscriptionsKeepsEngineWatcher) {
    ChildProcess child;
    ASSERT_GT(child.pid(), 0);
    std::mutex mutex;
    HostImports imports;
    auto watcher = std::make_shared<PeerExitWatcher>();
    IpcExporterWatches registry(mutex);
    registry.setWatcher(watcher);
    for (int i = 0; i < 2; ++i) {
        {
            std::lock_guard lock(mutex);
            ASSERT_TRUE(registry.watchLocked(child.pid(), imports));
            if (!registry.size()) GTEST_SKIP() << "pidfd is unavailable";
            EXPECT_EQ(watcher->subscriptionCount(), 1u);
        }
        registry.cancelAll();
        EXPECT_EQ(watcher->subscriptionCount(), 0u);
    }
}

TEST(IpcExporterWatchesTest, ClosingSegmentsPreservesOtherSubscribers) {
    auto region = mmap(nullptr, 4096, PROT_READ | PROT_WRITE,
                       MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(region, MAP_FAILED);
    std::shared_ptr<void> pending(region, [](void* p) { munmap(p, 4096); });
    std::weak_ptr<void> mapped = pending;
    ChildProcess child;
    const auto pid = child.pid();
    ASSERT_GT(pid, 0);
    auto watcher = std::make_shared<PeerExitWatcher>();
    std::mutex first_lock, second_lock;
    HostImports first;
    for (int id : {1, 2}) first[id].entries.push_back({pid, pending});
    std::map<int, std::vector<HostImport>> second;
    second[3] = {{pid, pending}, {0, {}}};
    IpcExporterWatches a(first_lock), b(second_lock);
    a.setWatcher(watcher);
    b.setWatcher(watcher);
    {
        std::lock_guard lock(first_lock);
        ASSERT_TRUE(a.watchLocked(pid, first));
        if (!a.size()) GTEST_SKIP() << "pidfd is unavailable";
        ASSERT_TRUE(a.watchLocked(pid, first));
    }
    {
        std::lock_guard lock(second_lock);
        ASSERT_TRUE(b.watchLocked(pid, second));
    }
    ASSERT_EQ(watcher->watchedPidCount(), 1u);
    ASSERT_EQ(watcher->subscriptionCount(), 2u);
    {
        std::lock_guard lock(first_lock);
        first.clear();
        EXPECT_EQ(a.size(), 1u);
    }
    EXPECT_EQ(watcher->subscriptionCount(), 2u);
    a.cancelAll();
    EXPECT_EQ(watcher->subscriptionCount(), 1u);
    child.exit();
    ASSERT_TRUE(child.reap());
    const auto deadline = std::chrono::steady_clock::now() + kTimeout;
    while (pending.use_count() > 1 &&
           std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(1ms);
    watcher->shutdown();
    ASSERT_EQ(second.at(3).size(), 1u);
    EXPECT_EQ(second.at(3).front().pid, 0);
    EXPECT_FALSE(mapped.expired());
    pending.reset();
    EXPECT_TRUE(mapped.expired());
}

TEST(IpcExporterWatchesTest, UninstallWaitsForMappingReleaseOutsideLock) {
    std::promise<void> entered, proceed;
    auto gate = proceed.get_future();
    auto region = mmap(nullptr, 4096, PROT_READ | PROT_WRITE,
                       MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(region, MAP_FAILED);
    std::shared_ptr<void> mapping(region, [&](void* p) {
        entered.set_value();
        gate.wait();
        munmap(p, 4096);
    });
    ChildProcess child;
    std::mutex mutex;
    HostImports imports;
    imports[1].entries.push_back({child.pid(), std::move(mapping)});
    auto watcher = std::make_shared<PeerExitWatcher>();
    IpcExporterWatches registry(mutex);
    registry.setWatcher(watcher);
    ReleaseCallback release(proceed);
    ASSERT_GT(child.pid(), 0);
    {
        std::lock_guard lock(mutex);
        ASSERT_TRUE(registry.watchLocked(child.pid(), imports));
        if (!registry.size()) GTEST_SKIP() << "pidfd is unavailable";
    }
    child.exit();
    ASSERT_EQ(entered.get_future().wait_for(kTimeout),
              std::future_status::ready);
    std::promise<void> started;
    auto done = std::async(std::launch::async, [&] {
        started.set_value();
        registry.cancelAll();
    });
    EXPECT_EQ(started.get_future().wait_for(kTimeout),
              std::future_status::ready);
    EXPECT_EQ(done.wait_for(50ms), std::future_status::timeout);
    release.release();
    EXPECT_EQ(done.wait_for(kTimeout), std::future_status::ready);
}

TEST(IpcExporterWatchesTest, MonitorLossKeepsLiveMappingsUntilExplicitClose) {
    ChildProcess live;
    ChildProcess trigger;
    ASSERT_GT(live.pid(), 0);
    ASSERT_GT(trigger.pid(), 0);
    std::promise<void> entered, proceed;
    auto gate = proceed.get_future();
    std::mutex mutex;
    HostImports imports;
    imports[1].entries.push_back({live.pid(), std::make_shared<int>(1)});
    std::weak_ptr<void> mapping = imports.at(1).entries.front().mapping;
    IpcExporterWatches registry(mutex);
    auto watcher = std::make_shared<PeerExitWatcher>();
    registry.setWatcher(watcher);
    ReleaseCallback release(proceed);
    SubscriptionId id;
    ASSERT_TRUE(watcher->watch(
        trigger.pid(),
        [&](pid_t) {
            entered.set_value();
            gate.wait();
        },
        &id));
    if (!id) GTEST_SKIP() << "pidfd is unavailable";
    {
        std::lock_guard lock(mutex);
        ASSERT_TRUE(registry.watchLocked(live.pid(), imports));
        ASSERT_EQ(registry.size(), 1u);
    }
    trigger.exit();
    ASSERT_EQ(entered.get_future().wait_for(kTimeout),
              std::future_status::ready);
    {
        ScopedFdLimit limit;
        ASSERT_TRUE(limit.lower(0));
        release.release();
        const auto deadline = std::chrono::steady_clock::now() + kTimeout;
        while (std::chrono::steady_clock::now() < deadline) {
            {
                std::lock_guard lock(mutex);
                if (!registry.size()) break;
            }
            std::this_thread::sleep_for(1ms);
        }
    }
    {
        std::lock_guard lock(mutex);
        ASSERT_EQ(registry.size(), 0u);
        EXPECT_FALSE(mapping.expired());
        EXPECT_TRUE(registry.watchLocked(live.pid(), imports));
        EXPECT_EQ(registry.size(), 0u);
    }
    watcher->shutdown();
    imports.clear();
    EXPECT_TRUE(mapping.expired());
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
