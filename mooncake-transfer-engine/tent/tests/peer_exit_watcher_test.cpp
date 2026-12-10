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

#include <gtest/gtest.h>
#include <poll.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <future>
#include <limits>
#include <string>
#include <thread>
#include <utility>

namespace {

thread_local int readiness_interrupts = 0;
thread_local int readiness_error = 0;
std::atomic<int> watcher_poll_error{0};

bool failReadinessProbe(nfds_t count, int timeout) {
    if (timeout == -1 && count >= 3) {
        const int error =
            watcher_poll_error.exchange(0, std::memory_order_acq_rel);
        if (error != 0) {
            errno = error;
            return true;
        }
        return false;
    }
    // Inject failures only into the calling test thread's readiness probe.
    if (count != 1 || timeout != 0) return false;
    if (readiness_interrupts > 0) {
        --readiness_interrupts;
        errno = EINTR;
        return true;
    }
    if (readiness_error != 0) {
        errno = std::exchange(readiness_error, 0);
        return true;
    }
    return false;
}

}  // namespace

extern "C" int __real_poll(pollfd*, nfds_t, int);

extern "C" int __wrap_poll(pollfd* fds, nfds_t count, int timeout) {
    if (failReadinessProbe(count, timeout)) return -1;
    return __real_poll(fds, count, timeout);
}

#ifdef __GLIBC__
// Fortified builds may call __poll_chk in place of poll.
extern "C" int __real___poll_chk(pollfd*, nfds_t, int, size_t);

extern "C" int __wrap___poll_chk(pollfd* fds, nfds_t count, int timeout,
                                 size_t size) {
    if (failReadinessProbe(count, timeout)) return -1;
    return __real___poll_chk(fds, count, timeout, size);
}
#endif

namespace mooncake {
namespace tent {

class PeerExitWatcherTestPeer {
   public:
    static PeerExitWatcher withOpener(PeerExitWatcher::PidfdOpener opener) {
        return PeerExitWatcher(std::move(opener));
    }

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
    SubscriptionId inflight_id, other_id, live_id;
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
    ASSERT_TRUE(watcher.watch(other_child.pid(), [](pid_t) {}, &live_id));
    ASSERT_NE(live_id, kInvalid);

    child.exit();
    ASSERT_EQ(callback_entered.wait_for(kTimeout), std::future_status::ready);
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
    ASSERT_TRUE(watcher.watch(child.pid(), unexpected_exit, &id,
                              unexpected_exit));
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

TEST(PeerExitWatcherTest, GracefulFallbackWhenPidfdUnsupportedOrDenied) {
    for (const int error : {ENOSYS, EPERM, EMFILE, ENFILE, ESRCH}) {
        auto watcher =
            PeerExitWatcherTestPeer::withOpener([error](pid_t, int& fd_error) {
                fd_error = error;
                return -1;
            });
        SubscriptionId id = 1;
        EXPECT_EQ(watcher.watch(
                      getpid() + 1, [](pid_t) { ADD_FAILURE(); }, &id),
                  error != ESRCH);
        EXPECT_EQ(id, kInvalid);
        EXPECT_FALSE(watcher.isRunning());
        EXPECT_EQ(watcher.watchedPidCount(), 0);
        EXPECT_EQ(watcher.subscriptionCount(), 0);
    }
}

TEST(PeerExitWatcherTest, RetriesPollInterruptDuringReadinessCheck) {
    ChildProcess child;
    ASSERT_GT(child.pid(), 0);
    PeerExitWatcher watcher;
    const auto unexpected_exit = [](pid_t) { ADD_FAILURE(); };
    SubscriptionId id = 1;

    readiness_interrupts = 2;
    const bool watched = watcher.watch(child.pid(), unexpected_exit, &id);
    const int interrupts_left = std::exchange(readiness_interrupts, 0);
    if (watched && id == kInvalid && interrupts_left == 2)
        GTEST_SKIP() << "pidfd is unavailable";
    ASSERT_TRUE(watched);
    ASSERT_NE(id, kInvalid);
    EXPECT_EQ(interrupts_left, 0);

    SubscriptionId second_id = 1;
    readiness_interrupts = 2;
    const bool watched_again =
        watcher.watch(child.pid(), unexpected_exit, &second_id);
    EXPECT_EQ(std::exchange(readiness_interrupts, 0), 0);
    ASSERT_TRUE(watched_again);
    ASSERT_NE(second_id, kInvalid);
    EXPECT_NE(second_id, id);

    readiness_error = EIO;
    SubscriptionId failed_id = 1;
    EXPECT_TRUE(watcher.watch(child.pid(), unexpected_exit, &failed_id));
    EXPECT_EQ(std::exchange(readiness_error, 0), 0);
    EXPECT_EQ(failed_id, kInvalid);
    EXPECT_EQ(watcher.subscriptionCount(), 2);

    PeerExitWatcher fresh_watcher;
    readiness_error = EIO;
    failed_id = 1;
    EXPECT_TRUE(fresh_watcher.watch(child.pid(), unexpected_exit, &failed_id));
    EXPECT_EQ(std::exchange(readiness_error, 0), 0);
    EXPECT_EQ(failed_id, kInvalid);
    EXPECT_FALSE(fresh_watcher.isRunning());
    EXPECT_EQ(fresh_watcher.watchedPidCount(), 0);
    EXPECT_EQ(fresh_watcher.subscriptionCount(), 0);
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
    ChildProcess first_child;
    ChildProcess second_child;
    ASSERT_GT(first_child.pid(), 0);
    ASSERT_GT(second_child.pid(), 0);
    auto watcher = std::make_shared<PeerExitWatcher>();
    const auto weak_state = PeerExitWatcherTestPeer::weakState(*watcher);
    auto first_lost = std::make_shared<std::promise<pid_t>>();
    auto second_lost = std::make_shared<std::promise<pid_t>>();
    auto first_lost_future = first_lost->get_future();
    auto second_lost_future = second_lost->get_future();
    SubscriptionId first_id = kInvalid;
    SubscriptionId second_id = kInvalid;

    ASSERT_TRUE(watcher->watch(
        first_child.pid(), [](pid_t) { ADD_FAILURE(); }, &first_id,
        [first_lost](pid_t pid) { first_lost->set_value(pid); }));
    if (first_id == kInvalid) GTEST_SKIP() << "pidfd is unavailable";

    watcher_poll_error.store(EIO, std::memory_order_release);
    ASSERT_TRUE(watcher->watch(
        second_child.pid(), [](pid_t) { ADD_FAILURE(); }, &second_id,
        [owner = watcher, second_lost](pid_t pid) {
            EXPECT_FALSE(owner->isRunning());
            auto sub_id = SubscriptionId{1};
            EXPECT_TRUE(
                owner->watch(pid, [](pid_t) { ADD_FAILURE(); }, &sub_id));
            EXPECT_EQ(sub_id, kInvalid);
            owner->shutdown();
            EXPECT_FALSE(owner->watch(pid, [](pid_t) {}));
            second_lost->set_value(pid);
        }));
    ASSERT_NE(second_id, kInvalid);
    watcher.reset();

    ASSERT_EQ(first_lost_future.wait_for(kTimeout), std::future_status::ready);
    ASSERT_EQ(second_lost_future.wait_for(kTimeout), std::future_status::ready);
    EXPECT_EQ(first_lost_future.get(), first_child.pid());
    EXPECT_EQ(second_lost_future.get(), second_child.pid());

    const auto deadline = std::chrono::steady_clock::now() + kTimeout;
    while (!weak_state.expired() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_TRUE(weak_state.expired());
    first_child.exit();
    second_child.exit();
    EXPECT_TRUE(first_child.reap());
    EXPECT_TRUE(second_child.reap());
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
