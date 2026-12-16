#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>

#include <ylt/util/tl/expected.hpp>

#include "replica.h"
#include "segment/usage.h"
#include "storage/storage_eviction_host.h"
#include "types.h"

namespace mooncake {

namespace eviction {
class Reclaimer;
}  // namespace eviction

struct DistributedStorageConfig;
class KvcsCapacityProvider;

// Owns KVCS capacity tracking and periodic high-watermark metadata/object
// eviction. Holds zero byte-level allocators and stops its refresh thread on
// Stop().
class KvcsManager final {
   public:
    KvcsManager();
    ~KvcsManager();

    KvcsManager(const KvcsManager&) = delete;
    KvcsManager& operator=(const KvcsManager&) = delete;

    // Lifetime: `host` references and `metadata_reclaimer` must stay alive
    // until Stop() / Reset() completes.
    [[nodiscard]] tl::expected<void, ErrorCode> Init(
        const DistributedStorageConfig& config, StorageEvictionHost host,
        eviction::Reclaimer& metadata_reclaimer, bool allow_eviction);

    void Start();
    void RequestStop();
    void Stop();

    [[nodiscard]] bool IsEnabled() const noexcept { return enabled_; }
    [[nodiscard]] DistributedFSDescriptor MakeDescriptor(
        uint64_t size) const noexcept;
    [[nodiscard]] DfsUsageSnapshot Usage() const;
    // Check under the key lock before publishing a new write. KVCS deletes
    // by logical key, so this fence survives a concurrent metadata removal.
    [[nodiscard]] bool IsDeleting(const std::string& key) const;

    // Test-only helpers.
    void ConfigureForTesting(
        std::unique_ptr<KvcsCapacityProvider> provider,
        StorageEvictionHost host, eviction::Reclaimer& metadata_reclaimer,
        bool eviction_enabled, double high_watermark, double low_watermark,
        bool allow_eviction = true,
        std::chrono::milliseconds check_interval = std::chrono::seconds(5));
    void RefreshAndEvictForTesting();

   private:
    struct EvictionState;

    void Reset() noexcept;
    void RefreshAndEvict();
    void RunEviction(const DfsUsageSnapshot& usage);
    void ThreadFunc();

    bool enabled_{false};
    std::unique_ptr<KvcsCapacityProvider> provider_;
    StorageEvictionHost host_;
    bool allow_eviction_{true};
    bool eviction_enabled_{false};
    double high_watermark_{0.9};
    double low_watermark_{0.7};
    std::chrono::milliseconds check_interval_{std::chrono::seconds(5)};

    // Leaf lock protecting `usage_` only; never held across provider I/O.
    mutable std::mutex usage_mutex_;
    DfsUsageSnapshot usage_;

    std::unique_ptr<EvictionState> eviction_;

    std::mutex thread_mutex_;
    std::condition_variable thread_cv_;
    std::thread refresh_thread_;
    bool running_{false};
};

}  // namespace mooncake
