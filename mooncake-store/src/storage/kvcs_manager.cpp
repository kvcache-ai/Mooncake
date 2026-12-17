#include "storage/kvcs_manager.h"

#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <functional>
#include <limits>
#include <utility>

#include "config/distributed_storage_config.h"
#include "eviction/evictor.h"
#include "eviction/policy.h"
#include "eviction/reclaimer.h"
#include "eviction/report_observers.h"
#include "master_metric_manager.h"
#include "metadata/namespace_table.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"
#include "storage/distributed/kvcs/kvcs_efc_target.h"

namespace mooncake {
namespace {

// Select in the same index order as the other eviction paths. Only keep
// publication identities across the state-lock boundary. An actual delete
// requires a fresh lease, policy and replica check under the key lock.
class DeleteCandidates final : public eviction::Reclaimer {
   public:
    tl::expected<eviction::Effect, ErrorCode> Apply(
        metadata::Namespace&, const route::WriteGuard& hold,
        const eviction::Plan& plan, const eviction::Report&) override {
        eviction::Effect effect;
        if (remaining == 0) {
            effect.exhausted = true;
            return effect;
        }
        objects.push_back({hold.ref(), plan});
        const uint64_t bytes = hold.metadata().TotalLength();
        remaining -= std::min(remaining, bytes);
        effect.exhausted = remaining == 0;
        return effect;
    }
    void TearDown(metadata::Namespace&, const route::WriteGuard&) override {
        LOG(FATAL) << "KVCS candidate selection cannot tear down metadata";
    }
    struct Candidate {
        route::ObjectRef ref;
        eviction::Plan plan;
    };
    std::vector<Candidate> objects;
    uint64_t remaining{0};
};

}  // namespace

struct KvcsManager::EvictionState {
    EvictionState(StorageEvictionHost& host, eviction::Reclaimer& reclaimer)
        : metadata(reclaimer),
          selector(*host.namespaces, *host.policy, candidates, {}) {}

    // Only the serial refresh worker mutates pending. Publish the hash
    // under the victim's KeySlot. Unrelated writers need no shared lock,
    // even while provider I/O is in flight. Verify collisions by key.
    eviction::Reclaimer& metadata;
    DeleteCandidates candidates;
    eviction::Evictor selector;
    static size_t Fingerprint(const std::string& key) {
        return std::hash<std::string>{}(key) | size_t{1};
    }
    std::atomic<size_t> pending_hash{0};
    std::mutex fence_mutex;  // protects pending's lifetime on exact checks
    std::optional<DeleteCandidates::Candidate> pending;
    bool deleted{false};

    bool Begin(StorageEvictionHost& host,
               DeleteCandidates::Candidate& candidate) {
        auto* ns = host.namespaces->Lookup(TenantId::Default());
        if (!ns) return false;
        auto hold = ns->objects.Write(candidate.ref);
        if (!hold || hold->state().is_processing) return false;
        auto& object = hold->metadata();
        const auto now = std::chrono::system_clock::now();
        if (object.IsHardPinned() || !object.IsLeaseExpired(now)) return false;
        auto current = host.policy->Decide(
            {ns->View(*hold), now, candidate.plan.fallback});
        if (!current || current->release != candidate.plan.release)
            return false;
        for (auto& replica : object.MutablePart(0).replicas()) {
            if (std::find(current->release.begin(), current->release.end(),
                          replica.id()) != current->release.end())
                replica.mark_removed();
        }
        std::lock_guard lock(fence_mutex);
        pending.emplace(std::move(candidate));
        pending_hash.store(Fingerprint(pending->ref.key),
                           std::memory_order_release);
        return true;
    }

    // A failure restores visibility only for the original publication and
    // replica IDs. A replacement must not inherit the old deletion.
    bool FinalizeLocked(StorageEvictionHost& host, eviction::Effect& effect,
                        eviction::Report& report) {
        auto* ns = host.namespaces->Lookup(TenantId::Default());
        if (!ns) return true;
        auto hold = ns->objects.Write(pending->ref);
        if (!hold) return true;
        const auto& plan = pending->plan;
        if (!deleted) {
            for (auto& replica : hold->metadata().MutablePart(0).replicas()) {
                if (replica.status() == ReplicaStatus::REMOVED &&
                    std::find(plan.release.begin(), plan.release.end(),
                              replica.id()) != plan.release.end())
                    replica.cancel_remove();
            }
            return true;
        }
        auto removed = metadata.Apply(*ns, *hold, plan, report);
        if (!removed) {
            // The remote object is gone. Retry only the metadata retirement
            // on the next refresh, keeping replacement writers fenced.
            LOG(ERROR) << "KVCS metadata retirement failed for " << hold->key()
                       << ", error=" << removed.error();
            return false;
        }
        effect = std::move(*removed);
        report.Add(effect);
        if (effect.needs_teardown) metadata.TearDown(*ns, *hold);
        return true;
    }

    bool Finish(StorageEvictionHost& host, eviction::Report& report) {
        if (!pending) return true;
        eviction::Effect effect;  // Release retired replicas outside the locks.
        bool finalized = false;
        const bool admitted = host.with_state_read_lock(
            [&] { finalized = FinalizeLocked(host, effect, report); });
        if (!admitted || !finalized) return false;

        std::lock_guard lock(fence_mutex);
        pending_hash.store(0, std::memory_order_release);
        pending.reset();
        deleted = false;
        return true;
    }

    enum class EvictStep { kEvicted, kSkipped, kStop };

    EvictStep EvictCandidate(KvcsManager& manager,
                             DeleteCandidates::Candidate& candidate,
                             eviction::Report& report, size_t& failed) {
        auto& host = manager.host_;
        bool ready = false;
        if (!host.with_state_read_lock([&] { ready = Begin(host, candidate); }))
            return EvictStep::kStop;
        if (!ready) return EvictStep::kSkipped;

        auto result = manager.provider_->DeleteObject(pending->ref.key);
        deleted = result.has_value();
        if (!result) {
            ++failed;
            LOG(ERROR) << "KVCS provider delete failed, key="
                       << pending->ref.key
                       << ", error=" << toString(result.error());
        }
        if (!Finish(host, report) || !result) return EvictStep::kStop;
        return EvictStep::kEvicted;
    }
};

bool KvcsManager::IsDeleting(const std::string& key) const {
    if (!eviction_) return false;
    const auto hash = eviction_->pending_hash.load(std::memory_order_acquire);
    if (!hash || hash != EvictionState::Fingerprint(key)) return false;
    std::lock_guard lock(eviction_->fence_mutex);
    return eviction_->pending && eviction_->pending->ref.key == key;
}

KvcsManager::KvcsManager() = default;

KvcsManager::~KvcsManager() { Stop(); }

void KvcsManager::Reset() noexcept {
    Stop();
    enabled_ = false;
    eviction_.reset();
    provider_.reset();
    host_ = {};
    allow_eviction_ = true;
    eviction_enabled_ = false;
    high_watermark_ = 0.9;
    low_watermark_ = 0.7;
    check_interval_ = std::chrono::seconds(5);
    std::lock_guard<std::mutex> lock(usage_mutex_);
    usage_ = {};
}

tl::expected<void, ErrorCode> KvcsManager::Init(
    const DistributedStorageConfig& config, StorageEvictionHost host,
    eviction::Reclaimer& metadata_reclaimer, bool allow_eviction) {
    Reset();
    if (!config.UsesKvcs() || !host.Valid() || host.policy == nullptr) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    enabled_ = true;
    auto target = LoadKvcsEfcTarget(config.object_storage_config_path);
    if (!target) {
        LOG(ERROR) << "Failed to load KVCS target capacity source";
        Reset();
        return tl::make_unexpected(target.error());
    }

    auto provider = CreateKvcsCapacityProvider(*target);
    if (!provider) {
        if (provider.error() == ErrorCode::NOT_SUPPORTED) {
            LOG(WARNING) << "KVCS SDK is unavailable; capacity refresh "
                            "is disabled";
            LOG(INFO) << "KVCS distributed object storage initialized without "
                         "DFS extent allocator, config={"
                      << config.FormatStr() << "}";
            return {};
        }
        LOG(ERROR) << "Failed to create KVCS capacity provider: "
                   << toString(provider.error());
        Reset();
        return tl::make_unexpected(provider.error());
    }

    provider_ = std::move(*provider);
    host_ = std::move(host);
    allow_eviction_ = allow_eviction;
    eviction_enabled_ = config.eviction_enabled;
    high_watermark_ = config.eviction_high_watermark;
    low_watermark_ = config.eviction_low_watermark;
    check_interval_ = config.eviction_check_interval;
    if (allow_eviction_ && eviction_enabled_)
        eviction_ = std::make_unique<EvictionState>(host_, metadata_reclaimer);

    LOG(INFO) << "KVCS distributed object storage initialized without "
                 "DFS extent allocator, config={"
              << config.FormatStr() << "}";
    return {};
}

void KvcsManager::Start() {
    if (!provider_) {
        return;
    }
    std::lock_guard<std::mutex> lock(thread_mutex_);
    if (running_) {
        return;
    }
    running_ = true;
    refresh_thread_ = std::thread(&KvcsManager::ThreadFunc, this);
    VLOG(1) << "action=start_kvcs_capacity_refresh_thread";
}

void KvcsManager::RequestStop() {
    {
        std::lock_guard<std::mutex> lock(thread_mutex_);
        if (!running_ && !refresh_thread_.joinable()) {
            return;
        }
        running_ = false;
    }
    thread_cv_.notify_all();
}

void KvcsManager::Stop() {
    RequestStop();
    if (refresh_thread_.joinable()) {
        refresh_thread_.join();
        VLOG(1) << "action=stop_kvcs_capacity_refresh_thread";
    }
}

DistributedFSDescriptor KvcsManager::MakeDescriptor(
    uint64_t size) const noexcept {
    DistributedFSDescriptor descriptor;
    descriptor.object_size = size;
    descriptor.aligned_size = size;
    descriptor.shard_idx = -1;
    return descriptor;
}

DfsUsageSnapshot KvcsManager::Usage() const {
    if (!enabled_ || !provider_) {
        return {};
    }
    std::lock_guard<std::mutex> lock(usage_mutex_);
    return usage_;
}

void KvcsManager::RefreshAndEvict() {
    if (!provider_ || !host_.admits_workers || !host_.admits_workers()) {
        return;
    }

    // A restore window may have suspended the metadata half of a delete.
    // Complete it before considering another victim, even below watermark.
    eviction::Report resumed;
    if (eviction_ && !eviction_->Finish(host_, resumed)) return;

    // Never hold usage_mutex_ or host read lock across provider I/O.
    auto capacity = provider_->GetCapacity();
    if (capacity) {
        {
            std::lock_guard<std::mutex> lock(usage_mutex_);
            usage_ = *capacity;
        }
        RunEviction(*capacity);
    } else {
        // Do not let a stale success drive a later watermark decision.
        {
            std::lock_guard<std::mutex> lock(usage_mutex_);
            usage_ = {};
        }
        VLOG(1) << "KVCS DFS capacity is unknown: "
                << toString(capacity.error());
    }
}

void KvcsManager::RunEviction(const DfsUsageSnapshot& usage) {
    if (!provider_ || !eviction_ || !eviction_enabled_ || !usage.enabled ||
        usage.capacity_bytes == 0 || !host_.with_state_read_lock) {
        return;
    }
    if (!allow_eviction_) {
        VLOG(1) << "KVCS DFS watermark eviction is disabled";
        return;
    }

    const long double high_bytes =
        static_cast<long double>(usage.capacity_bytes) * high_watermark_;
    if (static_cast<long double>(usage.used_bytes) <= high_bytes) {
        return;
    }

    const uint64_t low_bytes = static_cast<uint64_t>(
        static_cast<long double>(usage.capacity_bytes) * low_watermark_);
    if (usage.used_bytes <= low_bytes) {
        return;
    }
    const uint64_t target_bytes = usage.used_bytes - low_bytes;

    eviction::Report report;
    auto& candidates = eviction_->candidates;
    // A previously ordinary candidate can become pinned during another
    // delete. Refill once through the normal selector before giving up until
    // the next refresh. Never promote such a candidate to fallback in place.
    constexpr unsigned kMaxPasses = 2;
    size_t failed = 0;
    for (unsigned pass = 0;
         pass < kMaxPasses && report.released_bytes < target_bytes; ++pass) {
        candidates.objects.clear();
        candidates.remaining = target_bytes - report.released_bytes;
        if (!host_.with_state_read_lock([&] {
                auto selected = eviction_->selector.Run(
                    TenantId::Default(),
                    eviction::ByteGoal{.target_bytes = candidates.remaining});
                report.filed = std::max(report.filed, selected.filed);
            }))
            break;

        using EvictStep = EvictionState::EvictStep;
        bool refill = false;
        for (auto& candidate : candidates.objects) {
            const auto step =
                eviction_->EvictCandidate(*this, candidate, report, failed);
            if (step == EvictStep::kStop) {
                refill = false;
                break;
            }
            if (step == EvictStep::kSkipped) refill = true;
        }
        if (!refill) break;
    }
    candidates.objects.clear();
    eviction::MetricsObserver{}.OnRunEnd(
        eviction::Scope::Of(TenantId::Default()), report);
    auto& metrics = MasterMetricManager::instance();
    if (report.MadeProgress()) {
        metrics.inc_eviction_success(
            static_cast<int64_t>(report.evicted_objects),
            static_cast<int64_t>(std::min<uint64_t>(
                report.released_bytes,
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))));
    } else if (report.filed > 0) {
        metrics.inc_eviction_fail();
    }
    LOG(INFO) << "action=kvcs_dfs_watermark_eviction"
              << ", used_bytes=" << usage.used_bytes
              << ", capacity_bytes=" << usage.capacity_bytes
              << ", target_bytes=" << target_bytes
              << ", evicted_objects=" << report.evicted_objects
              << ", released_bytes=" << report.released_bytes
              << ", provider_delete_failures=" << failed;
}

void KvcsManager::ThreadFunc() {
    while (true) {
        {
            std::lock_guard<std::mutex> lock(thread_mutex_);
            if (!running_) {
                return;
            }
        }
        RefreshAndEvict();
        {
            std::unique_lock<std::mutex> lock(thread_mutex_);
            thread_cv_.wait_for(lock, check_interval_,
                                [this] { return !running_; });
            if (!running_) {
                return;
            }
        }
    }
}

void KvcsManager::ConfigureForTesting(
    std::unique_ptr<KvcsCapacityProvider> provider, StorageEvictionHost host,
    eviction::Reclaimer& metadata_reclaimer, bool eviction_enabled,
    double high_watermark, double low_watermark, bool allow_eviction,
    std::chrono::milliseconds check_interval) {
    Reset();
    enabled_ = true;
    provider_ = std::move(provider);
    host_ = std::move(host);
    allow_eviction_ = allow_eviction;
    eviction_enabled_ = eviction_enabled;
    high_watermark_ = high_watermark;
    low_watermark_ = low_watermark;
    check_interval_ = check_interval;
    if (provider_ && allow_eviction_ && eviction_enabled_ && host_.Valid() &&
        host_.policy != nullptr) {
        eviction_ = std::make_unique<EvictionState>(host_, metadata_reclaimer);
    }
}

void KvcsManager::RefreshAndEvictForTesting() { RefreshAndEvict(); }

}  // namespace mooncake
