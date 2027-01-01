#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>

#include "kv_event/kv_event_config.h"
#include "kv_event/kv_event_recovery.h"
#include "metadata/namespace_observer.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {

struct ObjectMetadata;

// Layer 0 observability publisher for standardized KV cache events (RFC #1527).
// Implements metadata::NamespaceObserver to translate route write-release and
// teardown transitions into ZMQ events, owning tenant clear epochs, clear
// counters, and the optional ZMQ transport behind an opaque pimpl so the header
// ABI is identical under ENABLE_KV_EVENTS=ON and OFF.
class KvEventPublisher final : public metadata::NamespaceObserver {
   public:
    static constexpr uint8_t kMediumCpu = 1u << 0;
    static constexpr uint8_t kMediumDisk = 1u << 1;
    static constexpr size_t kTenantEpochSlots = 1024;
    using EpochSnapshot = std::array<uint64_t, kTenantEpochSlots>;

    struct Stats {
        uint64_t published_batches{0};
        uint64_t published_events{0};
        uint64_t dropped_events{0};
        uint64_t skipped_keyless_events{0};
    };

    // Construction performs no socket bind and spawns no worker threads.
    // Call Start() after restore completes and before admitting producers.
    explicit KvEventPublisher(KvEventConfig config = {});
    ~KvEventPublisher() override;

    KvEventPublisher(const KvEventPublisher&) = delete;
    KvEventPublisher& operator=(const KvEventPublisher&) = delete;
    KvEventPublisher(KvEventPublisher&&) = delete;
    KvEventPublisher& operator=(KvEventPublisher&&) = delete;

    // The owner serializes Start and Stop, starts before admitting producers
    // and quiesces them before Stop. GetStats is lock-free and may run
    // concurrently at any time (including during and after Stop).
    ErrorCode Start();
    void Stop();

    bool enabled() const noexcept {
        return publishing_.load(std::memory_order_acquire);
    }

    Stats GetStats() const noexcept;

    using Scan =
        std::function<bool(const std::function<bool(KvRecoveryEvent)>&)>;
    std::optional<KvRecoveryPage> Recover(const KvRecoveryRequest& request,
                                          const Scan& scan);
    static uint8_t LiveMedia(const ObjectMetadata& metadata) {
        return ComputeMediaMasks(metadata).live;
    }

    // Enqueues removed tiers ("cpu", "disk") followed by stored tiers directly
    // from route-tracked bitmasks, into a bounded queue that drops the oldest
    // entry when full.
    void PublishTransition(std::string_view object_key,
                           std::string_view tenant_id,
                           std::string_view group_id,
                           std::string_view session_id, uint8_t removed_mask,
                           uint8_t stored_mask);

    void PublishCleared(std::string_view tenant_id = "");

    // Restore and overwrite helpers keeping ObjectState's KV masks private to
    // KvEventPublisher.
    static void SeedRestoredObject(const ObjectMetadata& metadata,
                                   route::ObjectState& state);
    static void InvalidateContent(route::ObjectState& state) noexcept;

    void OnBeforeTearDown(const TenantId& tenant_id,
                          const route::WriteGuard& guard) override;
    void OnWriteRelease(const TenantId& tenant_id,
                        const route::WriteGuard& guard) override;

    std::optional<uint64_t> ReadEpoch(const TenantId& tenant_id) const;
    std::optional<EpochSnapshot> SnapshotEpochs() const;
    void PublishClearedIfEpochUnchanged(const TenantId& tenant_id,
                                        uint64_t expected_epoch);
    void PublishClearedIfEpochUnchanged(const TenantId& tenant_id,
                                        const EpochSnapshot& baseline);

    void SetEpochTrackingForTesting(bool enabled);
    uint64_t cleared_published_count() const noexcept {
        return cleared_published_.load(std::memory_order_relaxed);
    }
    uint64_t cleared_suppressed_count() const noexcept {
        return cleared_suppressed_by_epoch_.load(std::memory_order_relaxed);
    }

   private:
    struct Transport;

    struct KvMediaMasks {
        // COMPLETE replicas whose handles are still valid (eligible to be
        // announced as `stored`).
        uint8_t live{0};
        // COMPLETE and pending REMOVED replicas still resident in `metadata`.
        // Keep already-announced tiers until cleanup or durable finalization
        // erases their records; REMOVED replicas cannot announce new tiers.
        uint8_t retained{0};
    };

    static KvMediaMasks ComputeMediaMasks(const ObjectMetadata& metadata);
    static size_t TenantEpochSlot(std::string_view tenant) noexcept {
        return std::hash<std::string_view>{}(tenant) % kTenantEpochSlots;
    }
    void BumpTenantEpoch(std::string_view tenant) noexcept;

    KvEventConfig config_;
    // Producers are quiesced before Stop. Admin scans pin the transport
    // under this mutex and release the lock before scanning metadata.
    std::mutex recovery_mutex_;
    std::shared_ptr<Transport> transport_;

    // Lock-free hot-path gates: single acquire load on KV-OFF with zero
    // pointer dereference.
    std::atomic<bool> publishing_{false};
    std::atomic<bool> tracking_epochs_{false};
    bool test_epoch_tracking_{false};

    // Cumulative lock-free counters preserved across Stop() with no transient
    // zero window. Isolate from the hot-path atomic gates above so ZMQ batch
    // flushes do not false-share with RPC readers.
    alignas(64) std::atomic<uint64_t> published_batches_{0};
    std::atomic<uint64_t> published_events_{0};
    std::atomic<uint64_t> dropped_events_{0};
    std::atomic<uint64_t> skipped_keyless_events_{0};

    alignas(64)
        std::array<std::atomic<uint64_t>, kTenantEpochSlots> tenant_epochs_{};
    std::atomic<uint64_t> cleared_published_{0};
    std::atomic<uint64_t> cleared_suppressed_by_epoch_{0};
};

}  // namespace mooncake
