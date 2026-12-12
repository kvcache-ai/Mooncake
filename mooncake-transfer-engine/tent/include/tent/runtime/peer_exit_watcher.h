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

#ifndef TENT_RUNTIME_PEER_EXIT_WATCHER_H_
#define TENT_RUNTIME_PEER_EXIT_WATCHER_H_

#include <sys/types.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace mooncake {
namespace tent {

// Read the current process's PID namespace link target, or return empty if
// neither /proc/self/ns/pid nor /proc/thread-self/ns/pid is readable.
std::string readCurrentPidNamespace();

// Parse an entire decimal string as a positive pid_t.
bool parsePositivePid(std::string_view text, pid_t& out_pid);

// PID monitoring requires identical, nonempty PID namespace identifiers.
bool isSamePidNamespace(std::string_view local_ns, std::string_view peer_ns);

class PeerExitWatcher {
   public:
    using ExitCallback = std::function<void(pid_t)>;
    using MonitorLostCallback = std::function<void(pid_t)>;
    using SubscriptionId = uint64_t;
    static constexpr SubscriptionId kInvalidSubscription = 0;

    PeerExitWatcher();
    ~PeerExitWatcher();

    PeerExitWatcher(const PeerExitWatcher&) = delete;
    PeerExitWatcher& operator=(const PeerExitWatcher&) = delete;

    // Register callbacks to run outside internal locks for `pid`:
    // - `on_exit(pid)` runs only when `pid` is confirmed to have exited.
    // - `on_monitor_lost(pid)` (optional) runs only if an already-accepted
    //   subscription loses monitoring because the watcher thread terminates on
    //   an unrecoverable poll() error (not during unwatch() or normal
    //   shutdown()). Callers should retain open mappings and fall back to
    //   explicit close/uninstall cleanup rather than treating monitor loss as
    //   exporter exit.
    // Returns false if stopped, `on_exit` is empty, or `pid` has already
    // exited. For self, nonpositive PIDs, or registration-time unavailability,
    // returns true with kInvalidSubscription so the caller can use its normal
    // cleanup path. Subscriptions for the same PID share one pidfd.
    bool watch(pid_t pid, ExitCallback on_exit,
               SubscriptionId* out_sub_id = nullptr,
               MonitorLostCallback on_monitor_lost = {});

    // Cancel a pending subscription and release its watch when it is the last
    // subscriber. A call from outside the watcher thread waits for an in-flight
    // invocation of this subscription to finish.
    void unwatch(SubscriptionId sub_id);

    // Stop monitoring and cancel outstanding subscriptions. Calls from outside
    // the watcher thread wait for it to exit. A callback can call shutdown(),
    // after which the thread finishes teardown when the callback returns.
    void shutdown();

    size_t watchedPidCount() const;
    size_t subscriptionCount() const;
    bool isRunning() const;

   private:
    friend class PeerExitWatcherTestPeer;
    using PidfdOpener = std::function<int(pid_t, int&)>;
    explicit PeerExitWatcher(PidfdOpener pidfd_opener);

    struct State;
    bool startLocked();
    const PidfdOpener pidfd_opener_;
    const std::shared_ptr<State> state_;
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_RUNTIME_PEER_EXIT_WATCHER_H_
