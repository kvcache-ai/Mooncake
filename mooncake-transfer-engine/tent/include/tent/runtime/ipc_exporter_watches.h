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

#pragma once

#include <glog/logging.h>
#include <unistd.h>

#include <algorithm>
#include <map>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "tent/runtime/peer_exit_watcher.h"

namespace mooncake::tent {

// The transport serializes registration and cache changes with its import
// mutex. Uninstall stops new imports before calling cancelAll without the lock.
class IpcExporterWatches {
   public:
    explicit IpcExporterWatches(std::mutex& mutex) : mutex_(mutex) {}
    IpcExporterWatches(const IpcExporterWatches&) = delete;
    IpcExporterWatches& operator=(const IpcExporterWatches&) = delete;
    ~IpcExporterWatches() { cancelAll(); }

    void setWatcher(std::shared_ptr<PeerExitWatcher> watcher) {
        std::lock_guard lock(mutex_);
        engine_watcher_ = std::move(watcher);
    }

    template <class Imports>
    bool watchLocked(pid_t pid, Imports& imports) {
        if (pid <= 0 || pid == getpid()) return true;
        // Pin the same watcher for all subscriptions until uninstall.
        if (!watcher_) {
            watcher_ = engine_watcher_ ? engine_watcher_
                                       : std::make_shared<PeerExitWatcher>();
        }

        auto on_exit = [this, &imports](pid_t peer) {
            std::vector<std::shared_ptr<void>> dropped;
            std::unique_lock lock(mutex_);
            if (!active_.count(peer)) return;
            for (auto& [id, segment] : imports) {
                std::erase_if(entries(segment), [&](auto& entry) {
                    if (entry.pid != peer) return false;
                    dropped.push_back(std::move(entry.mapping));
                    return true;
                });
            }
            // Keep the subscription visible until the driver has finished
            // unmapping, so uninstall can wait for this callback.
            releasing_ = peer;
            lock.unlock();
            LOG(INFO) << "Peer process " << peer << " exited; closing its "
                      << dropped.size() << " mapped buffer(s)";
            dropped.clear();
            lock.lock();
            releasing_ = 0;
            active_.erase(peer);
        };
        auto on_lost = [this](pid_t peer) {
            std::lock_guard lock(mutex_);
            active_.erase(peer);
        };
        auto [it, inserted] = active_.try_emplace(pid);
        if (!inserted) return pid != releasing_;
        const bool accepted =
            watcher_->watch(pid, on_exit, &it->second, on_lost);
        if (it->second == PeerExitWatcher::kInvalidSubscription)
            active_.erase(it);
        return accepted;
    }

    void cancelAll() {
        std::shared_ptr<PeerExitWatcher> watcher;
        decltype(active_) retired;
        {
            std::lock_guard lock(mutex_);
            retired.swap(active_);
            watcher = std::move(watcher_);
        }
        for (const auto& [pid, id] : retired) watcher->unwatch(id);
    }

    size_t size() const { return active_.size(); }

   private:
    template <class Segment>
    static auto& entries(Segment& segment) {
        if constexpr (requires { segment.entries; })
            return segment.entries;
        else
            return segment;
    }

    std::mutex& mutex_;
    std::shared_ptr<PeerExitWatcher> engine_watcher_;
    std::shared_ptr<PeerExitWatcher> watcher_;
    std::map<pid_t, PeerExitWatcher::SubscriptionId> active_;
    pid_t releasing_ = 0;
};

}  // namespace mooncake::tent
