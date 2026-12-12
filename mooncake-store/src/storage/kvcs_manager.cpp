#include "storage/kvcs_manager.h"

#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <utility>

#include "config/distributed_storage_config.h"
#include "eviction/evictor.h"
#include "eviction/report_observers.h"
#include "master_metric_manager.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"
#include "storage/distributed/kvcs/kvcs_efc_target.h"

namespace mooncake {
namespace {

// Provider deletion and metadata eviction share the object's key lock so a
// concurrent Put/Upsert cannot publish a replacement in between. A failed
// provider delete leaves metadata intact for the next capacity refresh.
class ProviderDeleteReclaimer final : public eviction::Reclaimer {
   public:
    ProviderDeleteReclaimer(KvcsCapacityProvider& provider,
                            eviction::Reclaimer& metadata_reclaimer)
        : provider_(provider), metadata_(metadata_reclaimer) {}

    bool SupportsParallel() const override {
        return metadata_.SupportsParallel();
    }

    tl::expected<eviction::Effect, ErrorCode> Apply(
        metadata::Namespace& ns, const route::WriteGuard& hold,
        const eviction::Plan& plan, const eviction::Report& report) override {
        auto deleted = provider_.DeleteObject(hold.key());
        if (deleted) {
            return metadata_.Apply(ns, hold, plan, report);
        }
        failures_.fetch_add(1, std::memory_order_relaxed);
        LOG(ERROR) << "KVCS DFS watermark provider delete failed, key="
                   << hold.key() << ", error=" << toString(deleted.error());
        return tl::make_unexpected(deleted.error());
    }

    void TearDown(metadata::Namespace& ns,
                  const route::WriteGuard& hold) override {
        metadata_.TearDown(ns, hold);
    }

    size_t TakeFailures() noexcept {
        return failures_.exchange(0, std::memory_order_relaxed);
    }

   private:
    KvcsCapacityProvider& provider_;
    eviction::Reclaimer& metadata_;
    std::atomic<size_t> failures_{0};
};

}  // namespace

struct KvcsManager::EvictionState {
    EvictionState(KvcsCapacityProvider& provider, StorageEvictionHost& host,
                  eviction::Reclaimer& metadata_reclaimer)
        : reclaimer(provider, metadata_reclaimer),
          evictor(*host.namespaces, *host.policy, reclaimer, {&metrics}) {}

    ProviderDeleteReclaimer reclaimer;
    eviction::MetricsObserver metrics;
    eviction::Evictor evictor;
};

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
    if (!host.Valid()) {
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
    eviction_ =
        std::make_unique<EvictionState>(*provider_, host_, metadata_reclaimer);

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

void KvcsManager::Stop() {
    {
        std::lock_guard<std::mutex> lock(thread_mutex_);
        if (!running_ && !refresh_thread_.joinable()) {
            return;
        }
        running_ = false;
    }
    thread_cv_.notify_all();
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
    if (!provider_ || !host_.with_state_read_lock) {
        return;
    }
    // Check worker admission before issuing remote provider I/O.
    if (!host_.with_state_read_lock([] {})) {
        return;
    }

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
        VLOG(1) << "KVCS DFS watermark eviction is disabled with OpLog";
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
    const bool admitted = host_.with_state_read_lock([&] {
        report = eviction_->evictor.Run(
            TenantId::Default(),
            eviction::ByteGoal{.target_bytes = target_bytes});
    });
    if (!admitted) {
        return;
    }

    const size_t failed = eviction_->reclaimer.TakeFailures();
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
    if (provider_ && host_.Valid()) {
        eviction_ = std::make_unique<EvictionState>(*provider_, host_,
                                                    metadata_reclaimer);
    }
}

void KvcsManager::RefreshAndEvictForTesting() { RefreshAndEvict(); }

}  // namespace mooncake
