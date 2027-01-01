// Copyright 2024 KVCache.AI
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

#include "tent/runtime/segment_manager.h"

#include <cassert>
#include <filesystem>
#include <set>

#include "tent/common/status.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/segment_registry.h"
#include "tent/common/utils/os.h"

namespace mooncake {
namespace tent {
namespace {
uint64_t nextManagerId() {
    static std::atomic<uint64_t> counter{0};
    return counter.fetch_add(1, std::memory_order_relaxed);
}
}  // namespace

SegmentManager::SegmentManager(std::unique_ptr<SegmentRegistry> agent)
    : next_id_(1),
      version_(0),
      manager_id_(nextManagerId()),
      registry_(std::move(agent)) {
    local_desc_ = std::make_shared<SegmentDesc>();
    subscribers_lock_ = std::make_shared<RWSpinlock>();
    subscribers_ = std::make_shared<std::unordered_set<std::string>>();
}

SegmentManager::~SegmentManager() {
    {
        std::lock_guard<std::mutex> guard(shared_mu_);
        fetch_stop_ = true;
    }
    fetch_cv_.notify_all();
    // A fetch blocked on an unresponsive peer holds its thread until the RPC
    // times out, as a blocking getRemoteCached() would.
    for (auto &thread : fetch_threads_) thread.join();
}

Status SegmentManager::openRemote(SegmentID &handle,
                                  const std::string &segment_name) {
    RWSpinlock::WriteGuard guard(lock_);
    if (name_to_id_map_.count(segment_name)) {
        handle = name_to_id_map_.at(segment_name);
    } else {
        handle = next_id_.fetch_add(1, std::memory_order_relaxed);
        name_to_id_map_[segment_name] = handle;
        id_to_name_map_[handle] = segment_name;
        LOG(INFO) << "Opened segment #" << handle << ": " << segment_name;
        version_.fetch_add(1, std::memory_order_relaxed);
    }
    return Status::OK();
}

Status SegmentManager::closeRemote(SegmentID handle) {
    {
        RWSpinlock::WriteGuard guard(lock_);
        if (!id_to_name_map_.count(handle))
            return Status::InvalidArgument("Invalid segment handle" LOC_MARK);
        auto segment_name = id_to_name_map_[handle];
        name_to_id_map_.erase(segment_name);
        id_to_name_map_.erase(handle);
        version_.fetch_add(1, std::memory_order_release);
    }
    // Not under lock_: a spinlock holder must not wait on a mutex. A fetch
    // still in flight finds its state gone and records nothing.
    std::lock_guard<std::mutex> shared_guard(shared_mu_);
    shared_remote_.erase(handle);
    remote_fetches_.erase(handle);
    return Status::OK();
}

Status SegmentManager::refreshRemote(const std::string &segment_name) {
    if (segment_name.empty()) {
        return Status::InvalidArgument("Empty segment name" LOC_MARK);
    }
    SegmentID handle = 0;
    {
        RWSpinlock::ReadGuard guard(lock_);
        auto it = name_to_id_map_.find(segment_name);
        if (it == name_to_id_map_.end()) {
            return Status::InvalidArgument("Segment not opened" LOC_MARK);
        }
        handle = it->second;
    }
    SegmentDescRef desc;
    CHECK_STATUS(getRemote(desc, handle));
    if (!desc) {
        return Status::InternalError(
            "Fetched null segment descriptor" LOC_MARK);
    }
    {
        RWSpinlock::ReadGuard guard(lock_);
        auto it = name_to_id_map_.find(segment_name);
        if (it == name_to_id_map_.end() || it->second != handle) {
            return Status::InvalidArgument(
                "Segment closed during refresh" LOC_MARK);
        }
    }
    // Advance version_ under shared_mu_ so concurrent publishRemote() calls
    // carrying older versions cannot repopulate shared_remote_, and drop any
    // cached entry or background fetch state for this handle. Stale in-flight
    // fetches carry an older generation and will be ignored when they complete.
    {
        std::lock_guard<std::mutex> shared_guard(shared_mu_);
        version_.fetch_add(1, std::memory_order_release);
        shared_remote_.erase(handle);
        remote_fetches_.erase(handle);
    }
    return Status::OK();
}

Status SegmentManager::updateLocal(
    const std::function<Status(SegmentDesc &)> &mutator) {
    std::lock_guard<std::mutex> g(local_update_mu_);
    // No concurrent writer exists (serialized by local_update_mu_), so
    // reading local_desc_ without local_desc_lock_ is safe here.
    auto next = std::make_shared<SegmentDesc>(*local_desc_);
    CHECK_STATUS(mutator(*next));
    // MLU installs this transport attribute once. Carry a publication number
    // even when an update removes the last MLU buffer, so importers can retire
    // its mapping. local_update_mu_ serializes the counter and the snapshot.
    if (next->type == SegmentType::Memory) {
        auto &attrs = std::get<MemorySegmentDesc>(next->detail).transport_attrs;
        auto it = attrs.find(MLU);
        if (it != attrs.end())
            it->second = std::to_string(
                local_desc_version_.load(std::memory_order_relaxed) + 1);
    }
    {
        std::unique_lock<std::shared_mutex> guard(local_desc_lock_);
        local_desc_ = std::move(next);
    }
    // Release pairs with the acquire load in getLocal(): a reader that
    // observes the new version must also observe the pointer swap above.
    // With a relaxed bump, on weakly-ordered architectures the version
    // store may become visible before the swap, letting a reader tag the
    // OLD snapshot with the NEW version — which its thread-local cache
    // would then serve until the next publication.
    local_desc_version_.fetch_add(1, std::memory_order_release);
    {
        std::lock_guard<std::mutex> jg(local_json_cache_mu_);
        local_json_cache_.reset();
    }
    return Status::OK();
}

Status SegmentManager::getRemoteCached(SegmentDesc *&desc, SegmentID handle) {
    SegmentDescRef ref;
    CHECK_STATUS(getRemoteCached(ref, handle));
    desc = ref.get();
    return Status::OK();
}

uint64_t SegmentManager::refreshThreadCache(RemoteSegmentCache &cache) {
    auto current_ts = getCurrentTimeInNano();
    auto current_version = version_.load(std::memory_order_acquire);
    if (current_ts - cache.last_refresh >
            static_cast<uint64_t>(TENT_SEGMENT_DESC_TTL_MS) * 1000000 ||
        cache.version != current_version) {
        cache.id_to_desc_map.clear();
        cache.last_refresh = current_ts;
        cache.version = current_version;
    }
    return current_ts;
}

const SegmentManager::CachedRemote *SegmentManager::findThreadEntry(
    RemoteSegmentCache &cache, SegmentID handle, uint64_t now) {
    auto it = cache.id_to_desc_map.find(handle);
    if (it == cache.id_to_desc_map.end()) return nullptr;
    if (now > it->second.fetched_at +
                  static_cast<uint64_t>(TENT_SEGMENT_DESC_TTL_MS) * 1000000) {
        cache.id_to_desc_map.erase(it);
        return nullptr;
    }
    return &it->second;
}

const SegmentManager::CachedRemote *SegmentManager::adoptShared(
    RemoteSegmentCache &cache, SegmentID handle, uint64_t now) {
    SharedRemoteEntry entry;
    {
        std::lock_guard<std::mutex> guard(shared_mu_);
        auto it = shared_remote_.find(handle);
        if (it == shared_remote_.end()) return nullptr;
        entry = it->second;
    }
    if (entry.version != cache.version ||
        now > entry.fetched_at +
                  static_cast<uint64_t>(TENT_SEGMENT_DESC_TTL_MS) * 1000000)
        return nullptr;
    auto &slot = cache.id_to_desc_map[handle];
    slot.desc = std::make_shared<SegmentDesc>(*entry.desc);
    slot.fetched_at = entry.fetched_at;
    return &slot;
}

void SegmentManager::publishRemote(SegmentID handle, const SegmentDescRef &desc,
                                   uint64_t version, uint64_t fetched_at) {
    {
        // A fetch that raced with openRemote/closeRemote is stale already.
        // Nor may a fetch that started earlier replace a later one.
        std::lock_guard<std::mutex> guard(shared_mu_);
        auto it = shared_remote_.find(handle);
        if (version_.load(std::memory_order_relaxed) == version &&
            (it == shared_remote_.end() || it->second.version != version ||
             it->second.fetched_at <= fetched_at))
            shared_remote_[handle] = {desc, version, fetched_at};
    }
    std::string peer_rpc_addr = desc->rpc_server_addr;
    std::string local_rpc_addr = getLocal()->rpc_server_addr;
    if (!peer_rpc_addr.empty() && !local_rpc_addr.empty()) {
        // Send a subscription request to enable proactive cache
        // invalidation. This is a best-effort mechanism to reduce stale
        // cache hits. Errors are logged and ignored; correctness should not
        // depend on this.
        ControlClient::subscribeSegmentUpdateAsync(peer_rpc_addr,
                                                   local_rpc_addr);
    } else {
        LOG(ERROR) << "Unexpected empty RPC address, peer: '" << peer_rpc_addr
                   << "', local: '" << local_rpc_addr << "'.";
    }
}

Status SegmentManager::getRemoteCached(SegmentDescRef &desc, SegmentID handle) {
    auto &cache = tl_remote_cache_.get();
    const auto now = refreshThreadCache(cache);
    const CachedRemote *entry = findThreadEntry(cache, handle, now);
    if (!entry) entry = adoptShared(cache, handle, now);
    if (!entry) {
        const auto version = version_.load(std::memory_order_relaxed);
        SegmentDescRef desc_ref;
        auto status = getRemote(desc_ref, handle);
        if (!status.ok()) return status;
        // The shared cache gets its own copy for the same reason.
        publishRemote(handle, std::make_shared<SegmentDesc>(*desc_ref), version,
                      now);
        entry = &(cache.id_to_desc_map[handle] = {desc_ref, now});
    }
    desc = entry->desc;
    assert(desc);
    return Status::OK();
}

Status SegmentManager::tryGetRemoteCached(SegmentDescRef &desc,
                                          SegmentID handle, bool &pending,
                                          uint64_t *fetched_at) {
    pending = false;
    auto &cache = tl_remote_cache_.get();
    const auto now = refreshThreadCache(cache);
    const CachedRemote *entry = findThreadEntry(cache, handle, now);
    if (!entry) entry = adoptShared(cache, handle, now);
    if (entry) {
        desc = entry->desc;
        if (fetched_at) *fetched_at = entry->fetched_at;
        return Status::OK();
    }
    {
        std::lock_guard<std::mutex> guard(shared_mu_);
        auto it = remote_fetches_.find(handle);
        if (it != remote_fetches_.end() && !it->second.inflight &&
            now < it->second.failed_at + kFailedFetchHoldNs)
            return it->second.error;
        startFetchLocked(handle);
    }
    pending = true;
    return Status::InternalError(
        "Segment descriptor is being fetched in the background" LOC_MARK);
}

void SegmentManager::startFetchLocked(SegmentID handle) {
    auto &fetch = remote_fetches_[handle];
    if (fetch.inflight || fetch_stop_) return;
    fetch.inflight = true;
    fetch.generation = ++next_fetch_gen_;
    fetch_queue_.emplace_back(handle, fetch.generation);
    // Grow while every thread is busy, so fetches stuck on unresponsive
    // peers do not hold up the others.
    if (fetch_queue_.size() > fetch_idle_ &&
        fetch_threads_.size() < kMaxFetchThreads)
        fetch_threads_.emplace_back([this] { fetchLoop(); });
    fetch_cv_.notify_one();
}

void SegmentManager::fetchLoop() {
    std::unique_lock<std::mutex> guard(shared_mu_);
    while (true) {
        ++fetch_idle_;
        fetch_cv_.wait(guard,
                       [this] { return fetch_stop_ || !fetch_queue_.empty(); });
        --fetch_idle_;
        if (fetch_stop_) return;
        const auto [handle, gen] = fetch_queue_.front();
        fetch_queue_.pop_front();
        auto pre_it = remote_fetches_.find(handle);
        if (pre_it == remote_fetches_.end() ||
            pre_it->second.generation != gen) {
            continue;
        }
        // Sample version_ and started under shared_mu_ together with the
        // generation check so a concurrent refreshRemote() cannot advance
        // version_ between validation and sampling.
        const auto version = version_.load(std::memory_order_acquire);
        const auto started = getCurrentTimeInNano();
        guard.unlock();
        SegmentDescRef desc;
        Status status = getRemote(desc, handle);
        if (status.ok()) publishRemote(handle, desc, version, started);
        guard.lock();
        // Only a failure is remembered, for the hold; closeRemote() or
        // refreshRemote() may have removed or superseded the state meanwhile.
        auto it = remote_fetches_.find(handle);
        if (it == remote_fetches_.end() || it->second.generation != gen)
            continue;
        if (status.ok()) {
            remote_fetches_.erase(it);
        } else {
            it->second.inflight = false;
            it->second.failed_at = getCurrentTimeInNano();
            it->second.error = status;
        }
    }
}

Status SegmentManager::getRemote(SegmentDescRef &desc, SegmentID handle) {
    // Only the id_to_name lookup needs the lock.
    std::string segment_name;
    {
        RWSpinlock::ReadGuard guard(lock_);
        auto it = id_to_name_map_.find(handle);
        if (it == id_to_name_map_.end()) {
            return Status::InvalidArgument("Invalid segment handle" LOC_MARK);
        }
        segment_name = it->second;
    }
    if (segment_name.starts_with(kLocalFileSegmentPrefix)) {
        CHECK_STATUS(makeFileRemote(desc, segment_name));
    } else {
        if (!registry_) {
            return Status::InternalError(
                "Segment registry is not initialized" LOC_MARK);
        }
        CHECK_STATUS(registry_->getSegmentDesc(desc, segment_name));
    }
    return Status::OK();
}

Status SegmentManager::getRemote(SegmentDescRef &desc,
                                 const std::string &segment_name) {
    return registry_->getSegmentDesc(desc, segment_name);
}

void SegmentManager::dropUnlessNewer(SegmentID handle, uint64_t fetched_at) {
    tl_remote_cache_.get().id_to_desc_map.erase(handle);
    std::lock_guard<std::mutex> guard(shared_mu_);
    auto it = shared_remote_.find(handle);
    if (it != shared_remote_.end() && it->second.fetched_at <= fetched_at)
        shared_remote_.erase(it);
}

Status SegmentManager::invalidateRemote(SegmentID handle) {
    if (handle == LOCAL_SEGMENT_ID) return Status::OK();
    auto &cache = tl_remote_cache_.get();
    cache.id_to_desc_map.erase(handle);
    std::lock_guard<std::mutex> guard(shared_mu_);
    shared_remote_.erase(handle);
    return Status::OK();
}

Status SegmentManager::invalidateAllCacheForRemote(
    const std::string &segment_name) {
    // TODO: Optimize if this becomes a bottleneck.
    // Currently, this invalidates all cached segments globally instead of
    // targeting just the specified segment. This is acceptable because
    // segment updates should be infrequent.
    // A per-segment versioning scheme could be more precise but it could
    // introduce additional complexity and might slightly degrade the
    // fast-path performance of `getRemoteCached`.
    (void)segment_name;
    version_.fetch_add(1, std::memory_order_release);
    return Status::OK();
}

void SegmentManager::addSubscriber(const std::string &subscriber_addr) {
    RWSpinlock::WriteGuard guard(*subscribers_lock_);
    subscribers_->insert(subscriber_addr);
}

Status SegmentManager::makeFileRemote(SegmentDescRef &desc,
                                      const std::string &segment_name) {
    std::string path = segment_name.substr(kLocalFileSegmentPrefix.length());
    if (!file_desc_basepath_.empty()) {
        if (file_desc_basepath_.ends_with("/"))
            path = file_desc_basepath_ + path;
        else
            path = file_desc_basepath_ + "/" + path;
    }

    struct stat st;
    if (stat(path.c_str(), &st) || !S_ISREG(st.st_mode))
        return Status::InvalidArgument(std::string("Invalid path: ") + path);

    desc = std::make_shared<SegmentDesc>();
    desc->name = segment_name;
    desc->type = SegmentType::File;
    desc->machine_id = getLocal()->machine_id;
    FileSegmentDesc detail;
    FileBufferDesc buffer;
    buffer.path = path;
    buffer.length = st.st_size;
    buffer.offset = 0;
    detail.buffers.push_back(buffer);
    desc->detail = detail;
    return Status::OK();
}

std::shared_ptr<const std::string> SegmentManager::getLocalDumpedJson() {
    // Capture the snapshot together with its publication version so a slow
    // dump of an older snapshot can never overwrite the cache entry computed
    // from a newer one. Acquire keeps the tag conservative: the snapshot
    // read below is then guaranteed to be at least as new as the tag.
    auto version = local_desc_version_.load(std::memory_order_acquire);
    auto snapshot = getLocal();
    {
        std::lock_guard<std::mutex> g(local_json_cache_mu_);
        if (local_json_cache_ && local_json_cache_version_ == version)
            return local_json_cache_;
    }
    json j = *snapshot;
    auto computed = std::make_shared<const std::string>(j.dump());

    std::lock_guard<std::mutex> g(local_json_cache_mu_);
    // Store only if no publication happened since we sampled `version`;
    // otherwise this dump is already outdated and must not evict a cache
    // entry computed from a newer snapshot.
    if (local_desc_version_.load(std::memory_order_relaxed) == version &&
        !local_json_cache_) {
        local_json_cache_ = computed;
        local_json_cache_version_ = version;
    }
    return computed;
}

Status SegmentManager::synchronizeLocal() {
    {
        // Serialize {snapshot, put} pairs: without this, a put carrying an
        // older snapshot could complete after (and overwrite) one carrying a
        // newer snapshot in the registry, hiding a completed registration
        // from peers until the next synchronizeLocal call.
        std::lock_guard<std::mutex> g(local_sync_mu_);
        auto snapshot = getLocal();
        CHECK_STATUS(registry_->putSegmentDesc(snapshot));
    }

    std::vector<std::string> subscribers_snapshot;
    {
        RWSpinlock::ReadGuard guard(*subscribers_lock_);
        subscribers_snapshot.reserve(subscribers_->size());
        for (const auto &subscriber : *subscribers_) {
            subscribers_snapshot.emplace_back(subscriber);
        }
    }

    // Avoid holding the lock while issuing RPCs. Since the async RPC is
    // based on coroutine, the callback might be executed on the current thread
    // (e.g., if an error occurs before the first suspension point).
    // Holding the lock here could lead to a deadlock.
    for (const auto &subscriber : subscribers_snapshot) {
        // Remove subscribers that have failed (e.g., peer might shutdown)
        // to avoid repeated RPC failures.
        ControlClient::notifySegmentUpdatedAsync(
            subscriber, getLocal()->name,
            /* on_failure */
            [subscribers = subscribers_, lock = subscribers_lock_, subscriber] {
                RWSpinlock::WriteGuard guard(*lock);
                subscribers->erase(subscriber);
            });
    }
    return Status::OK();
}

Status SegmentManager::deleteLocal() {
    return registry_->deleteSegmentDesc(getLocal()->name);
}

}  // namespace tent
}  // namespace mooncake
