#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "common/mutex.h"
#include "client/heartbeat_type.h"
#include "common/p2p_rpc_types.h"
#include "master/p2p_segment_manager.h"
#include "common/types.h"

namespace mooncake {

struct P2PClientHealthState {
    P2PClientStatus status = P2PClientStatus::UNDEFINED;
    std::chrono::steady_clock::time_point last_heartbeat;
};

/**
 * @brief Records a P2P client's health state, endpoint and mounted tiers.
 */
class P2PClientMeta final {
   public:
    P2PClientMeta(const UUID& client_id, const std::string& ip_address,
                  uint16_t rpc_port, int64_t disconnect_timeout_sec,
                  int64_t crash_timeout_sec);
    ~P2PClientMeta();

    auto mount_segment(const P2PSegment& segment)
        -> tl::expected<void, ErrorCode>;
    auto unmount_segment(const UUID& segment_id)
        -> tl::expected<void, ErrorCode>;
    auto get_segments() -> tl::expected<std::vector<P2PSegment>, ErrorCode>;
    auto query_segments(const std::string& segment_name)
        -> tl::expected<std::pair<size_t, size_t>, ErrorCode>;
    auto query_segment(const UUID& segment_id)
        -> tl::expected<P2PSegment, ErrorCode>;
    auto check_segment_available(const UUID& segment_id) const
        -> tl::expected<void, ErrorCode>;
    auto query_ip() -> tl::expected<std::vector<std::string>, ErrorCode>;

    using SegmentRemovalCallback = std::function<void(const UUID& segment_id)>;
    void set_segment_removal_callback(SegmentRemovalCallback cb);

    /**
     * @brief Update heartbeat timestamp and health status.
     * Attention: if client is CRASHED, the heartbeat will not be updated.
     * @return std::pair<P2PClientStatus, P2PClientStatus> {old_status,
     * new_status}
     */
    std::pair<P2PClientStatus, P2PClientStatus> heartbeat();

    /**
     * @brief Update health status based on the last heartbeat timestamp.
     * @return std::pair<P2PClientStatus, P2PClientStatus> {old_status,
     * new_status}
     */
    std::pair<P2PClientStatus, P2PClientStatus> check_health();
    void recycle_meta();

    UUID get_client_id() const { return client_id_; }
    P2PClientHealthState get_health_state() const;
    bool is_health() const;

    auto update_segment_usages(const std::vector<TierUsageInfo>& usages)
        -> SyncSegmentMetaResult;
    size_t get_available_capacity() const;

    const std::string& get_ip_address() const { return ip_address_; }
    uint16_t get_rpc_port() const { return rpc_port_; }

    void mark_registered() { registered_ = true; }

    /**
     * @brief Compute a write candidate from config-eligible segments.
     *
     * Applies tag_filters, priority_limit and top_tier_only. The score is the
     * raw free ratio over eligible tiers. Callers check current health and
     * object size for each key, allowing recovery during a batch.
     *
     * @return std::nullopt for recycled metadata or no eligible capacity.
     *         A full tier still produces a candidate with zero free capacity.
     */
    std::optional<P2PWriteCandidate> get_write_route_candidate(
        const P2PWriteRouteConfig& config) const;

    // Last valid client report; liveness remains in health_state_.
    void set_service_state(P2PClientServiceState state) {
        service_state_.store(state, std::memory_order_release);
    }
    P2PClientServiceState get_service_state() const {
        return service_state_.load(std::memory_order_acquire);
    }
    bool is_ready() const {
        return get_service_state() == P2PClientServiceState::ONLINE;
    }

   private:
    auto inner_status_check_() const -> tl::expected<void, ErrorCode>;
    void inner_update_heartbeat_();
    std::pair<P2PClientStatus, P2PClientStatus> inner_update_health_status_();
    void apply_health_transition_(P2PClientStatus old_status,
                                  P2PClientStatus new_status);
    std::string health_to_string_(P2PClientStatus status) const;
    /// Free/total capacity over the segments eligible for write-route scoring.
    struct CapacityStat {
        size_t free = 0;
        size_t total = 0;
    };
    // Aggregates eligible free/total capacity under one segment read lock.
    CapacityStat get_write_score_capacity_(
        const std::vector<std::string>& tag_filters, int priority_limit,
        bool top_tier_only) const;

   private:
    const int64_t disconnect_timeout_sec_;
    const int64_t crash_timeout_sec_;

    mutable SharedMutex client_mutex_;
    UUID client_id_;
    P2PClientHealthState health_state_ GUARDED_BY(client_mutex_);
    bool recycled_ GUARDED_BY(client_mutex_){false};
    // A temporary meta may be destroyed after losing a registration race. It
    // must not remove metric series owned by the registered meta with the same
    // client ID.
    bool registered_{false};
    std::string ip_address_;
    uint16_t rpc_port_ = 0;
    P2PSegmentManager segment_manager_;
    SegmentRemovalCallback segment_removal_cb_;
    std::atomic<P2PClientServiceState> service_state_{
        P2PClientServiceState::INITIALIZING};
};

}  // namespace mooncake
