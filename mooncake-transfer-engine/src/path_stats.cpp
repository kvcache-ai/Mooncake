// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//     http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "path_stats.h"

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <charconv>
#include <cstdlib>
#include <cstring>
#include <limits>

namespace mooncake {
namespace {

// Squares of larger latencies (over ~35 minutes) are clamped so that one
// sample cannot overflow the sum of squares.
constexpr uint64_t kMaxSquaredLatencyUs = uint64_t{1} << 31;

uint64_t steadyClockMs() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

template <typename T>
T envOr(const char* name, T fallback, T min_value, T max_value) {
    const char* value = std::getenv(name);
    if (!value) return fallback;
    const char* end = value + std::strlen(value);
    T parsed{};
    const auto [ptr, ec] = std::from_chars(value, end, parsed);
    if (ec == std::errc() && ptr == end && parsed >= min_value &&
        parsed <= max_value)
        return parsed;
    LOG(WARNING) << "Invalid " << name << "=" << value << " (valid range ["
                 << min_value << ", " << max_value << "]); using " << fallback;
    return fallback;
}

void saturatingAdd(uint64_t& sum, uint64_t value) {
    if (__builtin_add_overflow(sum, value, &sum))
        sum = std::numeric_limits<uint64_t>::max();
}

// Threads that share a path add their in-flight bytes to different slots, so
// that submissions and completions do not contend on one cache line. Readers
// sum the slots; a slot alone can go negative when a task is submitted and
// observed on different threads.
constexpr size_t kInflightSlots = 8;

size_t inflightSlot() {
    static std::atomic<size_t> next_slot{0};
    thread_local const size_t slot =
        next_slot.fetch_add(1, std::memory_order_relaxed) % kInflightSlots;
    return slot;
}

std::atomic<uint64_t> next_registry_id{1};

}  // namespace

size_t pathStatsSizeClass(uint64_t bytes) {
    if (bytes < 2 * kPathStatsMinClassBytes) return 0;
    const size_t log2 = 63 - __builtin_clzll(bytes / kPathStatsMinClassBytes);
    return std::min(log2, kPathStatsSizeClasses - 1);
}

class PathStatsEntry {
   public:
    PathStatsEntry(const void* transport_param, std::string name_param,
                   uint64_t target_param, uint32_t slice_count)
        : transport(transport_param),
          name(std::move(name_param)),
          target(target_param),
          slice_count_(slice_count),
          slices_(std::make_unique<Slice[]>(slice_count)) {}

    struct Bucket {
        std::atomic<uint64_t> count{0};
        std::atomic<uint64_t> bytes{0};
        std::atomic<uint64_t> latency_us_sum{0};
        std::atomic<uint64_t> latency_us_sq_sum{0};
        std::atomic<uint64_t> failures{0};
    };
    struct Slice {
        // now_ms / slice_ms + 1 of the slice these buckets hold; 0 = unused.
        std::atomic<uint64_t> epoch{0};
        std::array<Bucket, kPathStatsSizeClasses> buckets;
    };

    void record(uint64_t epoch, size_t size_class, uint64_t bytes,
                uint64_t latency_us, bool completed) {
        Slice& slice = slices_[epoch % slice_count_];
        if (slice.epoch.load(std::memory_order_acquire) != epoch) {
            // Rotation happens once per slice per path; the lock keeps two
            // writers from both clearing the slot. A writer that already
            // passed the check above may still land in the slot after it is
            // reused one full window later; that sample is then counted in
            // the newer slice, which is harmless for a moving estimate.
            std::lock_guard<std::mutex> lock(rotate_mutex_);
            const uint64_t seen = slice.epoch.load(std::memory_order_relaxed);
            if (seen > epoch) return;  // older than the window
            if (seen < epoch) {
                for (auto& bucket : slice.buckets) {
                    bucket.count.store(0, std::memory_order_relaxed);
                    bucket.bytes.store(0, std::memory_order_relaxed);
                    bucket.latency_us_sum.store(0, std::memory_order_relaxed);
                    bucket.latency_us_sq_sum.store(0,
                                                   std::memory_order_relaxed);
                    bucket.failures.store(0, std::memory_order_relaxed);
                }
                slice.epoch.store(epoch, std::memory_order_release);
            }
        }
        Bucket& bucket = slice.buckets[size_class];
        if (!completed) {
            bucket.failures.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        const uint64_t clamped = std::min(latency_us, kMaxSquaredLatencyUs);
        bucket.count.fetch_add(1, std::memory_order_relaxed);
        bucket.bytes.fetch_add(bytes, std::memory_order_relaxed);
        bucket.latency_us_sum.fetch_add(latency_us, std::memory_order_relaxed);
        bucket.latency_us_sq_sum.fetch_add(clamped * clamped,
                                           std::memory_order_relaxed);
    }

    // Adds every slice in (current_epoch - slice_count, current_epoch].
    void accumulate(
        uint64_t current_epoch,
        std::array<PathStatsBucket, kPathStatsSizeClasses>& out) const {
        for (uint32_t i = 0; i < slice_count_; ++i) {
            const Slice& slice = slices_[i];
            const uint64_t epoch = slice.epoch.load(std::memory_order_acquire);
            if (epoch == 0 || epoch > current_epoch ||
                current_epoch - epoch >= slice_count_)
                continue;
            for (size_t c = 0; c < kPathStatsSizeClasses; ++c) {
                const Bucket& bucket = slice.buckets[c];
                saturatingAdd(out[c].count,
                              bucket.count.load(std::memory_order_relaxed));
                saturatingAdd(out[c].bytes,
                              bucket.bytes.load(std::memory_order_relaxed));
                saturatingAdd(
                    out[c].latency_us_sum,
                    bucket.latency_us_sum.load(std::memory_order_relaxed));
                saturatingAdd(
                    out[c].latency_us_sq_sum,
                    bucket.latency_us_sq_sum.load(std::memory_order_relaxed));
                saturatingAdd(out[c].failures,
                              bucket.failures.load(std::memory_order_relaxed));
            }
        }
    }

    void addInflight(int64_t bytes) {
        inflight_[inflightSlot()].bytes.fetch_add(bytes,
                                                  std::memory_order_relaxed);
    }
    int64_t inflight() const {
        int64_t sum = 0;
        for (const InflightSlot& slot : inflight_)
            sum += slot.bytes.load(std::memory_order_relaxed);
        return sum;
    }

    const void* const transport;
    const std::string name;
    const uint64_t target;
    std::atomic<bool> retired{false};

   private:
    struct alignas(64) InflightSlot {
        std::atomic<int64_t> bytes{0};
    };

    const uint32_t slice_count_;
    std::unique_ptr<Slice[]> slices_;
    std::mutex rotate_mutex_;
    std::array<InflightSlot, kInflightSlots> inflight_;
};

namespace {

// Per-thread cache of path lookups: a task on a path the thread has seen
// takes no lock. An entry is valid for one registry (ids are never reused,
// unlike addresses) and one generation of retireTransport() calls.
struct CachedPath {
    uint64_t registry_id = 0;
    uint64_t generation = 0;
    const void* transport = nullptr;
    uint64_t target = 0;
    PathStatsEntry* path = nullptr;
};
constexpr size_t kCachedPaths = 16;
thread_local std::array<CachedPath, kCachedPaths> cached_paths;

// The key hash differs between targets of one transport only in its low bits,
// which also pick the shard; mix it so that those targets spread over slots.
size_t cachedPathSlot(size_t hash) {
    return static_cast<size_t>((uint64_t{hash} * 0x9e3779b97f4a7c15ULL) >> 32) %
           kCachedPaths;
}

}  // namespace

size_t PathStatsRegistry::KeyHash::operator()(const Key& key) const {
    const auto ptr = reinterpret_cast<uintptr_t>(key.transport);
    return std::hash<uint64_t>{}(key.target ^ (ptr * 0x9e3779b97f4a7c15ULL));
}

PathStatsRegistry::PathStatsRegistry(Options options)
    : id_(next_registry_id.fetch_add(1, std::memory_order_relaxed)),
      slice_ms_(std::max<uint64_t>(
          1, options.window_ms / std::max<uint32_t>(1, options.slices))),
      slice_count_(std::max<uint32_t>(1, options.slices)),
      max_paths_(options.max_paths),
      clock_ms_(options.clock_ms ? std::move(options.clock_ms)
                                 : std::function<uint64_t()>(steadyClockMs)),
      overflow_(std::make_unique<PathStatsEntry>(
          nullptr, "other", std::numeric_limits<uint64_t>::max(),
          slice_count_)) {}

PathStatsRegistry::~PathStatsRegistry() = default;

PathStatsRegistry* PathStatsRegistry::instanceIfEnabled() {
    // Transports and stats readers may be destroyed in either order; keep
    // the registry and its paths alive until process exit.
    static PathStatsRegistry* const registry = []() -> PathStatsRegistry* {
        const char* enabled = std::getenv("MC_TE_PATH_STATS");
        if (!enabled || std::strcmp(enabled, "1") != 0) return nullptr;
        Options options;
        options.window_ms = envOr<uint64_t>("MC_TE_PATH_STATS_WINDOW_MS",
                                            options.window_ms, 1, 3600000);
        options.slices =
            envOr<uint32_t>("MC_TE_PATH_STATS_SLICES", options.slices, 1, 600);
        options.max_paths = envOr<size_t>("MC_TE_PATH_STATS_MAX",
                                          options.max_paths, 0, 1 << 20);
        LOG(INFO) << "Transfer Engine path stats enabled: window "
                  << options.window_ms << " ms in " << options.slices
                  << " slices, at most " << options.max_paths << " paths";
        return new PathStatsRegistry(std::move(options));
    }();
    return registry;
}

uint64_t PathStatsRegistry::nowMs() const { return clock_ms_(); }

PathStatsEntry* PathStatsRegistry::onStart(const void* transport,
                                           const char* transport_name,
                                           uint64_t target, uint64_t bytes) {
    const Key key{transport, target};
    const size_t hash = KeyHash{}(key);
    // Load the generation before the lookup: a retireTransport() that
    // unlinks the path afterwards also changes the generation.
    const uint64_t generation = generation_.load(std::memory_order_acquire);
    CachedPath& cached = cached_paths[cachedPathSlot(hash)];
    PathStatsEntry* path;
    if (cached.registry_id == id_ && cached.generation == generation &&
        cached.transport == transport && cached.target == target) {
        path = cached.path;
    } else {
        path = findOrAddPath(key, hash, transport_name);
        cached = CachedPath{id_, generation, transport, target, path};
    }
    path->addInflight(static_cast<int64_t>(bytes));
    return path;
}

PathStatsEntry* PathStatsRegistry::findOrAddPath(const Key& key, size_t hash,
                                                 const char* transport_name) {
    Shard& shard = shards_[hash % kShards];
    PathStatsEntry* path = nullptr;
    {
        std::shared_lock<std::shared_mutex> lock(shard.mutex);
        const auto it = shard.paths.find(key);
        if (it != shard.paths.end()) path = it->second;
    }
    if (!path) {
        std::unique_lock<std::shared_mutex> lock(shard.mutex);
        const auto it = shard.paths.find(key);
        if (it != shard.paths.end()) {
            path = it->second;
        } else {
            std::lock_guard<std::mutex> owned_lock(owned_mutex_);
            if (owned_.size() >= max_paths_) {
                if (!overflow_used_.exchange(true, std::memory_order_relaxed))
                    LOG(WARNING)
                        << "Transfer Engine path stats reached " << max_paths_
                        << " paths; further paths share the overflow "
                           "entry (raise MC_TE_PATH_STATS_MAX)";
                path = overflow_.get();
            } else {
                owned_.push_back(std::make_unique<PathStatsEntry>(
                    key.transport, transport_name ? transport_name : "unknown",
                    key.target, slice_count_));
                path = owned_.back().get();
            }
            // Map overflow keys too, so later lookups take the shared lock
            // only.
            shard.paths.emplace(key, path);
        }
    }
    return path;
}

void PathStatsRegistry::onEnd(PathStatsEntry* path, uint64_t bytes,
                              uint64_t latency_us, bool completed,
                              bool record_sample) {
    if (!path) return;
    path->addInflight(-static_cast<int64_t>(bytes));
    if (!record_sample) return;
    path->record(nowMs() / slice_ms_ + 1, pathStatsSizeClass(bytes), bytes,
                 latency_us, completed);
}

void PathStatsRegistry::snapshotPath(const PathStatsEntry& path,
                                     uint64_t now_ms,
                                     PathStatsSnapshot& out) const {
    path.accumulate(now_ms / slice_ms_ + 1, out.window);
    const int64_t inflight = path.inflight();
    saturatingAdd(out.inflight_bytes,
                  inflight > 0 ? static_cast<uint64_t>(inflight) : 0);
}

std::optional<PathStatsSnapshot> PathStatsRegistry::get(
    const std::vector<const void*>& transports, uint64_t target) const {
    std::vector<const PathStatsEntry*> paths;
    for (const void* transport : transports) {
        const Key key{transport, target};
        const Shard& shard = shards_[KeyHash{}(key) % kShards];
        std::shared_lock<std::shared_mutex> lock(shard.mutex);
        const auto it = shard.paths.find(key);
        // An overflowed key has no statistics of its own.
        if (it != shard.paths.end() && it->second != overflow_.get())
            paths.push_back(it->second);
    }
    if (paths.empty()) return std::nullopt;
    const uint64_t now_ms = nowMs();
    PathStatsSnapshot result;
    result.target = target;
    result.window_ms = std::max<uint64_t>(
        1, (slice_count_ - 1) * slice_ms_ + now_ms % slice_ms_);
    for (const PathStatsEntry* path : paths) {
        if (!result.transport.empty()) result.transport += ',';
        result.transport += path->name;
        snapshotPath(*path, now_ms, result);
    }
    return result;
}

std::vector<PathStatsSnapshot> PathStatsRegistry::list(
    const std::vector<const void*>& transports) const {
    std::vector<const PathStatsEntry*> paths;
    {
        std::lock_guard<std::mutex> lock(owned_mutex_);
        paths.reserve(owned_.size() + 1);
        for (const auto& path : owned_) {
            if (path->retired.load(std::memory_order_relaxed)) continue;
            if (!transports.empty() &&
                std::find(transports.begin(), transports.end(),
                          path->transport) == transports.end())
                continue;
            paths.push_back(path.get());
        }
    }
    if (overflow_used_.load(std::memory_order_relaxed))
        paths.push_back(overflow_.get());
    const uint64_t now_ms = nowMs();
    const uint64_t window_ms = std::max<uint64_t>(
        1, (slice_count_ - 1) * slice_ms_ + now_ms % slice_ms_);
    std::vector<PathStatsSnapshot> result;
    result.reserve(paths.size());
    for (const PathStatsEntry* path : paths) {
        auto& snapshot = result.emplace_back();
        snapshot.target = path->target;
        snapshot.transport = path->name;
        snapshot.window_ms = window_ms;
        snapshotPath(*path, now_ms, snapshot);
    }
    return result;
}

void PathStatsRegistry::retireTransport(const void* transport) {
    for (Shard& shard : shards_) {
        std::unique_lock<std::shared_mutex> lock(shard.mutex);
        for (auto it = shard.paths.begin(); it != shard.paths.end();) {
            if (it->first.transport != transport) {
                ++it;
                continue;
            }
            if (it->second != overflow_.get())
                it->second->retired.store(true, std::memory_order_relaxed);
            it = shard.paths.erase(it);
        }
    }
    // After unlinking: a thread that sees the new generation also sees the
    // paths gone, so it cannot cache one of them again.
    generation_.fetch_add(1, std::memory_order_acq_rel);
}

}  // namespace mooncake
