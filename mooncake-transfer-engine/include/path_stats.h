// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//     http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef MOONCAKE_PATH_STATS_H
#define MOONCAKE_PATH_STATS_H

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace mooncake {

// Windowed transfer statistics per (transport instance, target segment),
// queried in-process by cost estimators (RFC #5937). Unlike the Prometheus
// counters in TransferEngineMetrics and RailMetricsRegistry, these are split
// by destination and by transfer size, and only cover a recent window, so a
// caller can fit `latency = a + b * bytes` for one path without keeping raw
// samples.
//
// Opt-in with MC_TE_PATH_STATS=1. MC_TE_PATH_STATS_WINDOW_MS (default 10000)
// sets the window, split into MC_TE_PATH_STATS_SLICES (default 10) slices;
// MC_TE_PATH_STATS_MAX (default 1024) bounds the number of paths, extra paths
// share one overflow entry. All four are read through GlobalConfig.

inline constexpr size_t kPathStatsSizeClasses = 13;
inline constexpr uint64_t kPathStatsMinClassBytes = 4096;

// Size class i covers [4 KiB << i, 4 KiB << (i + 1)) bytes. Class 0 also
// holds smaller transfers and the last class everything from 16 MiB up.
size_t pathStatsSizeClass(uint64_t bytes);

struct PathStatsBucket {
    uint64_t count = 0;           // tasks that completed
    uint64_t bytes = 0;           // their payload bytes
    uint64_t latency_us_sum = 0;  // submit to completion, per task
    uint64_t latency_us_sq_sum = 0;
    uint64_t failures = 0;  // tasks that failed, were canceled or timed out
};

struct PathStatsSnapshot {
    uint64_t target = 0;    // SegmentID within the owning engine
    std::string transport;  // Transport::getName(), "other" for overflow
    // Bytes of tasks submitted on this path that are not terminal yet.
    // Counted for every task whether or not the window still covers it.
    uint64_t inflight_bytes = 0;
    // Sum over the slices that the window covers at the time of the query.
    std::array<PathStatsBucket, kPathStatsSizeClasses> window{};
    uint64_t window_ms = 0;
};

// One path's counters. PathStatsRegistry owns it for as long as the registry
// lives, so a pointer held by an in-flight task stays valid even after
// retireTransport() unlinks the path.
class PathStatsEntry;

class PathStatsRegistryTestPeer;

class PathStatsRegistry {
   public:
    struct Options {
        // Slices are window_ms / slices long, rounded up to a whole
        // millisecond, and as many of them as cover window_ms are kept (at
        // most `slices`). windowMs() is window_ms rounded up to a whole
        // number of slices.
        uint64_t window_ms = 10000;
        uint32_t slices = 10;
        size_t max_paths = 1024;
        // Milliseconds from an arbitrary epoch; tests inject a fake clock.
        std::function<uint64_t()> clock_ms;
    };

    explicit PathStatsRegistry(Options options);
    ~PathStatsRegistry();
    PathStatsRegistry(const PathStatsRegistry&) = delete;
    PathStatsRegistry& operator=(const PathStatsRegistry&) = delete;

    // The process-wide registry, created from GlobalConfig on first use, or
    // nullptr unless MC_TE_PATH_STATS enables it. Each MultiTransport holds a
    // reference, so the registry outlives the tasks that point into it.
    static std::shared_ptr<PathStatsRegistry> instanceIfEnabled();

    // `transport` identifies the transport instance (it scopes `target`,
    // whose numbering is per engine); `transport_name` is copied when the
    // path is first seen. Never returns nullptr.
    PathStatsEntry* onStart(const void* transport, const char* transport_name,
                            uint64_t target, uint64_t bytes);
    // Pair of onStart for the same task and byte count. `completed` false
    // records a failure; `record_sample` false only releases inflight bytes
    // (e.g. a task refused before any slice was posted).
    void onEnd(PathStatsEntry* path, uint64_t bytes, uint64_t latency_us,
               bool completed, bool record_sample = true);

    // Tasks spanning several targets are not attributed to any path.
    void onMixedTargetTask() {
        mixed_target_tasks_.fetch_add(1, std::memory_order_relaxed);
    }
    uint64_t mixedTargetTasks() const {
        return mixed_target_tasks_.load(std::memory_order_relaxed);
    }

    // Merge of every live path to `target` owned by one of `transports`.
    // `transport` of the result joins the names with ','.
    std::optional<PathStatsSnapshot> get(
        const std::vector<const void*>& transports, uint64_t target) const;
    // Live paths of `transports` (all live paths if empty), plus the
    // overflow entry once used.
    std::vector<PathStatsSnapshot> list(
        const std::vector<const void*>& transports = {}) const;

    // Unlink the paths of a transport that is being destroyed, so that a new
    // transport allocated at the same address starts from empty paths.
    void retireTransport(const void* transport);

    uint64_t windowMs() const { return slice_ms_ * slice_count_; }
    uint32_t sliceCount() const { return slice_count_; }

   private:
    friend class PathStatsRegistryTestPeer;

    struct Key {
        const void* transport;
        uint64_t target;
        bool operator==(const Key& other) const {
            return transport == other.transport && target == other.target;
        }
    };
    struct KeyHash {
        size_t operator()(const Key& key) const;
    };
    struct Shard {
        mutable std::shared_mutex mutex;
        std::unordered_map<Key, PathStatsEntry*, KeyHash> paths;
    };
    static constexpr size_t kShards = 16;

    uint64_t nowMs() const;
    PathStatsEntry* findOrAddPath(const Key& key, size_t hash,
                                  const char* transport_name);
    void snapshotPath(const PathStatsEntry& path, uint64_t now_ms,
                      PathStatsSnapshot& out) const;

    // Identifies this registry in the per-thread path caches, which outlive
    // registries that tests create and destroy.
    const uint64_t id_;
    const uint64_t slice_ms_;
    const uint32_t slice_count_;
    const size_t max_paths_;
    const std::function<uint64_t()> clock_ms_;

    std::array<Shard, kShards> shards_;
    // Owns every path ever created; guarded by owned_mutex_. Lock order:
    // a shard mutex may be held when taking owned_mutex_, never the reverse.
    // Never shrinks, since in-flight tasks may still point to a retired
    // path: max_paths_ bounds the paths created over the registry's life,
    // those of destroyed transports included.
    mutable std::mutex owned_mutex_;
    std::vector<std::unique_ptr<PathStatsEntry>> owned_;
    std::unique_ptr<PathStatsEntry> overflow_;
    std::atomic<bool> overflow_used_{false};
    std::atomic<uint64_t> mixed_target_tasks_{0};
    // Changed by every retireTransport(); invalidates per-thread caches.
    // Read by every task, so it gets a cache line of its own.
    alignas(64) std::atomic<uint64_t> generation_{0};
};

}  // namespace mooncake

#endif  // MOONCAKE_PATH_STATS_H
