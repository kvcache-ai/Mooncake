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

#include <glog/logging.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <charconv>
#include <condition_variable>
#include <exception>
#include <map>
#include <mutex>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace mooncake {
namespace tent {
namespace {

constexpr short kExitEvents = POLLIN | POLLERR | POLLHUP | POLLNVAL;

int openPidfd(pid_t pid, int& error) {
#ifdef SYS_pidfd_open
    const int fd = static_cast<int>(syscall(SYS_pidfd_open, pid, 0));
    error = fd < 0 ? errno : 0;
    return fd;
#else
    (void)pid;
    error = ENOSYS;
    return -1;
#endif
}

enum class PidfdReadiness { kPending, kExited, kError };

PidfdReadiness pidfdReady(int fd) {
    pollfd pfd{fd, POLLIN, 0};
    int result;
    do {
        result = poll(&pfd, 1, 0);
    } while (result < 0 && errno == EINTR);
    if (result < 0) return PidfdReadiness::kError;
    if (result > 0 && (pfd.revents & kExitEvents))
        return PidfdReadiness::kExited;
    return PidfdReadiness::kPending;
}

struct Fd {
    Fd() = default;
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;

    // The registry owns each descriptor until it is retired.
    ~Fd() {
        if (value >= 0) close(value);
    }

    int value = -1;
};

}  // namespace

struct PeerExitWatcher::State {
    struct Subscription {
        ExitCallback on_exit;
        MonitorLostCallback on_monitor_lost;
    };

    struct WatchedPid {
        std::unique_ptr<Fd> fd;
        SubscriptionId first_sub_id;
        std::map<SubscriptionId, Subscription> callbacks;
    };

    void wakeLocked();
    void shutdown(bool destroying = false);
    void run();

    // mu_ protects the watch tables, callback dispatch state, and worker state.
    std::mutex mu_;
    std::unordered_map<pid_t, WatchedPid> watched_pids_;
    std::unordered_map<SubscriptionId, pid_t> subscriptions_;
    // IDs moved out of the watched tables but still eligible for dispatch.
    std::unordered_set<SubscriptionId> pending_callbacks_;
    SubscriptionId next_sub_id_ = 1;
    SubscriptionId active_callback_sub_ = kInvalidSubscription;
    std::condition_variable cb_done_cv_;

    std::unique_ptr<Fd> wakeup_fd_;
    std::thread thread_;
    std::thread::id watcher_thread_id_;
    bool shutting_down_ = false;
    bool monitor_lost_ = false;
    bool joining_ = false;
    std::condition_variable joined_cv_;
};

std::string readCurrentPidNamespace() {
    std::array<char, 128> buffer;
    for (const char* path : {"/proc/self/ns/pid", "/proc/thread-self/ns/pid"}) {
        const ssize_t size = readlink(path, buffer.data(), buffer.size());
        if (size > 0 && static_cast<size_t>(size) < buffer.size()) {
            return std::string(buffer.data(), size);
        }
    }
    return {};
}

bool parsePositivePid(std::string_view text, pid_t& out_pid) {
    if (text.empty()) return false;
    pid_t pid = 0;
    const char* end = text.data() + text.size();
    const auto result = std::from_chars(text.data(), end, pid);
    if (result.ec != std::errc{} || result.ptr != end || pid <= 0) return false;
    out_pid = pid;
    return true;
}

bool isSamePidNamespace(std::string_view local_ns, std::string_view peer_ns) {
    return !local_ns.empty() && local_ns == peer_ns;
}

PeerExitWatcher::PeerExitWatcher() : PeerExitWatcher(openPidfd) {}

PeerExitWatcher::PeerExitWatcher(PidfdOpener pidfd_opener)
    : pidfd_opener_(std::move(pidfd_opener)),
      state_(std::make_shared<State>()) {}

PeerExitWatcher::~PeerExitWatcher() { state_->shutdown(/*destroying=*/true); }

bool PeerExitWatcher::startLocked() {
    auto wakeup = std::make_unique<Fd>();
    wakeup->value = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (wakeup->value < 0) {
        PLOG_EVERY_N(WARNING, 100)
            << "Could not create peer exit watcher eventfd";
        return false;
    }
    try {
        state_->thread_ = std::thread([state = state_] { state->run(); });
    } catch (const std::system_error& error) {
        LOG_FIRST_N(WARNING, 5)
            << "Could not start peer exit watcher thread: " << error.what();
        return false;
    }
    state_->wakeup_fd_ = std::move(wakeup);
    state_->watcher_thread_id_ = state_->thread_.get_id();
    return true;
}

void PeerExitWatcher::State::wakeLocked() {
    if (!wakeup_fd_) return;
    while (eventfd_write(wakeup_fd_->value, 1) < 0) {
        if (errno == EINTR) continue;
        // A saturated counter already makes poll return.
        if (errno != EAGAIN) PLOG(ERROR) << "Could not wake peer exit watcher";
        break;
    }
}

bool PeerExitWatcher::watch(pid_t pid, ExitCallback on_exit,
                            SubscriptionId* out_sub_id,
                            MonitorLostCallback on_monitor_lost) {
    if (out_sub_id) *out_sub_id = kInvalidSubscription;
    auto& state = *state_;
    std::lock_guard lock(state.mu_);
    if (state.shutting_down_ || !on_exit) return false;
    if (state.monitor_lost_ || pid <= 0 || pid == getpid()) return true;

    auto peer = state.watched_pids_.find(pid);
    std::unique_ptr<Fd> fd;
    if (peer == state.watched_pids_.end()) {
        fd = std::make_unique<Fd>();
        int error = 0;
        fd->value = pidfd_opener_(pid, error);
        if (fd->value < 0) {
            if (error == ESRCH) return false;
            LOG_FIRST_N(WARNING, 5) << "Cannot monitor peer PID " << pid
                                    << " with pidfd (errno " << error << ")";
            return true;
        }
    }
    const auto readiness = pidfdReady(fd ? fd->value : peer->second.fd->value);
    if (readiness == PidfdReadiness::kExited) return false;
    if (readiness == PidfdReadiness::kError) {
        PLOG_EVERY_N(WARNING, 100)
            << "Could not check pidfd readiness for peer PID " << pid;
        return true;
    }
    if (fd) {
        if (!state.thread_.joinable() && !startLocked()) return true;
        peer = state.watched_pids_
                   .try_emplace(
                       pid,
                       State::WatchedPid{std::move(fd), state.next_sub_id_, {}})
                   .first;
        state.wakeLocked();
    }

    const SubscriptionId id = state.next_sub_id_++;
    peer->second.callbacks.emplace(
        id, State::Subscription{std::move(on_exit),
                                std::move(on_monitor_lost)});
    state.subscriptions_.emplace(id, pid);
    if (out_sub_id) *out_sub_id = id;
    return true;
}

void PeerExitWatcher::unwatch(SubscriptionId sub_id) {
    if (sub_id == kInvalidSubscription) return;
    // Destroy captured objects outside the lock because they can re-enter.
    std::map<SubscriptionId, State::Subscription>::node_type callback;
    std::unique_ptr<Fd> retired;
    auto& state = *state_;
    std::unique_lock lock(state.mu_);
    const auto sub = state.subscriptions_.find(sub_id);
    if (sub != state.subscriptions_.end()) {
        const auto peer = state.watched_pids_.find(sub->second);
        callback = peer->second.callbacks.extract(sub_id);
        state.subscriptions_.erase(sub);
        if (peer->second.callbacks.empty()) {
            retired = std::move(peer->second.fd);
            state.watched_pids_.erase(peer);
            state.wakeLocked();
        }
    }
    state.pending_callbacks_.erase(sub_id);
    if (std::this_thread::get_id() != state.watcher_thread_id_) {
        state.cb_done_cv_.wait(
            lock, [&] { return state.active_callback_sub_ != sub_id; });
    }
}

void PeerExitWatcher::shutdown() { state_->shutdown(); }

void PeerExitWatcher::State::shutdown(bool destroying) {
    std::thread worker;
    {
        std::unique_lock lock(mu_);
        if (!shutting_down_) {
            shutting_down_ = true;
            wakeLocked();
        }
        if (std::this_thread::get_id() == watcher_thread_id_) {
            // The worker owns State through cleanup. Leave the handle available
            // for an external join unless the watcher itself is being
            // destroyed.
            if (destroying && thread_.joinable()) thread_.detach();
            return;
        }
        joined_cv_.wait(lock, [&] { return !joining_; });
        if (!thread_.joinable()) return;
        joining_ = true;
        worker.swap(thread_);
    }
    worker.join();
    {
        std::lock_guard lock(mu_);
        joining_ = false;
    }
    joined_cv_.notify_all();
}

void PeerExitWatcher::State::run() {
    struct PollPeer {
        pid_t pid;
        SubscriptionId first_sub_id;
    };
    struct Invocation {
        SubscriptionId id;
        pid_t pid;
        std::function<void(pid_t)> callback;
    };

    auto dispatch = [&](std::vector<Invocation>& items, bool check_shutdown,
                        const char* kind) {
        for (auto& invocation : items) {
            {
                std::lock_guard lock(mu_);
                if (check_shutdown && shutting_down_) break;
                if (!pending_callbacks_.erase(invocation.id)) continue;
                active_callback_sub_ = invocation.id;
            }
            try {
                invocation.callback(invocation.pid);
            } catch (const std::exception& error) {
                LOG(ERROR) << "Peer " << kind << " callback failed for PID "
                           << invocation.pid << ": " << error.what();
            } catch (...) {
                LOG(ERROR) << "Peer " << kind << " callback failed for PID "
                           << invocation.pid;
            }
            invocation.callback = {};
            {
                std::lock_guard lock(mu_);
                active_callback_sub_ = kInvalidSubscription;
            }
            cb_done_cv_.notify_all();
        }
        items.clear();
    };

    std::vector<pollfd> pollfds;
    std::vector<PollPeer> peers;
    std::vector<Invocation> callbacks;
    std::vector<std::unique_ptr<Fd>> retired_fds;
    std::vector<std::map<SubscriptionId, Subscription>> retired_subs;
    for (;;) {
        pollfds.clear();
        peers.clear();
        {
            std::lock_guard lock(mu_);
            if (shutting_down_) break;
            const int wakeup_fd = wakeup_fd_->value;
            // Drain before taking the snapshot. Any later removal wakes poll
            // even if its fd is closed before the thread enters poll().
            eventfd_t value;
            if (eventfd_read(wakeup_fd, &value) < 0 && errno != EAGAIN &&
                errno != EINTR) {
                PLOG(ERROR) << "Could not drain peer exit watcher eventfd";
            }
            pollfds.push_back({wakeup_fd, POLLIN, 0});
            for (const auto& [pid, peer] : watched_pids_) {
                peers.push_back({pid, peer.first_sub_id});
                pollfds.push_back({peer.fd->value, POLLIN, 0});
            }
        }

        const int result = poll(pollfds.data(), pollfds.size(), -1);
        if (result < 0) {
            const int error = errno;
            if (error == EINTR) continue;
            LOG(ERROR) << "Peer exit watcher poll failed (errno " << error
                       << "); notifying active subscriptions of monitor loss";
            std::vector<Invocation> lost_callbacks;
            decltype(watched_pids_) retired;
            std::unique_ptr<Fd> wakeup;
            {
                std::lock_guard lock(mu_);
                if (!shutting_down_) {
                    monitor_lost_ = true;
                    for (auto& [pid, peer] : watched_pids_) {
                        for (auto& [id, sub] : peer.callbacks) {
                            if (sub.on_monitor_lost) {
                                lost_callbacks.push_back(
                                    {id, pid, std::move(sub.on_monitor_lost)});
                                pending_callbacks_.insert(id);
                            }
                            subscriptions_.erase(id);
                        }
                    }
                    retired.swap(watched_pids_);
                    subscriptions_.clear();
                    wakeup = std::move(wakeup_fd_);
                }
            }
            retired.clear();
            wakeup.reset();
            dispatch(lost_callbacks, /*check_shutdown=*/false, "monitor-lost");
            break;
        }

        {
            std::lock_guard lock(mu_);
            if (shutting_down_) break;
            for (size_t i = 0; i < peers.size(); ++i) {
                if (!(pollfds[i + 1].revents & kExitEvents)) continue;
                const auto& [pid, first_sub_id] = peers[i];
                const auto peer = watched_pids_.find(pid);
                // A replacement watch can reuse both the PID and the fd.
                if (peer == watched_pids_.end() ||
                    peer->second.first_sub_id != first_sub_id) {
                    continue;
                }
                for (auto& [id, sub] : peer->second.callbacks) {
                    callbacks.push_back({id, pid, std::move(sub.on_exit)});
                    pending_callbacks_.insert(id);
                    subscriptions_.erase(id);
                }
                retired_fds.push_back(std::move(peer->second.fd));
                retired_subs.push_back(std::move(peer->second.callbacks));
                watched_pids_.erase(peer);
            }
        }
        const size_t exited = retired_fds.size();
        retired_fds.clear();
        retired_subs.clear();
        if (exited)
            VLOG(1) << "Peer exit watcher observed " << exited << " exits";

        dispatch(callbacks, /*check_shutdown=*/true, "exit");
    }

    // Keep the worker identity valid while destroying any captures that may
    // re-enter shutdown(). No poll call can still be using these descriptors.
    {
        decltype(watched_pids_) retired;
        std::unique_ptr<Fd> wakeup;
        {
            std::lock_guard lock(mu_);
            retired.swap(watched_pids_);
            subscriptions_.clear();
            pending_callbacks_.clear();
            wakeup = std::move(wakeup_fd_);
        }
    }
    std::lock_guard lock(mu_);
    watcher_thread_id_ = {};
}

size_t PeerExitWatcher::watchedPidCount() const {
    std::lock_guard lock(state_->mu_);
    return state_->watched_pids_.size();
}

size_t PeerExitWatcher::subscriptionCount() const {
    std::lock_guard lock(state_->mu_);
    return state_->subscriptions_.size();
}

bool PeerExitWatcher::isRunning() const {
    std::lock_guard lock(state_->mu_);
    return !state_->shutting_down_ && !state_->monitor_lost_ &&
           state_->thread_.joinable();
}

}  // namespace tent
}  // namespace mooncake
