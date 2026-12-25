#pragma once

#include <boost/functional/hash.hpp>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "common/mutex.h"
#include "client/heartbeat_type.h"
#include "common/p2p_rpc_types.h"
#include "master/p2p_client_meta.h"
#include "common/types.h"

namespace mooncake {

class P2PRecordOpLogTestPeer;

/**
 * @brief Manages P2P clients' lifecycle and heartbeat state.
 */
class P2PClientManager final {
   public:
    P2PClientManager(int64_t disconnect_timeout_sec, int64_t crash_timeout_sec,
                     ViewVersionId view_version);
    ~P2PClientManager();

    void start();
    void stop();

    void start_client_monitor();
    void stop_client_monitor();

    auto register_client(const P2PRegisterClientRequest& req)
        -> tl::expected<ViewVersionId, ErrorCode>;
    auto unregister_client(const UUID& client_id)
        -> tl::expected<ViewVersionId, ErrorCode>;
    auto heartbeat(const P2PHeartbeatRequest& req)
        -> tl::expected<P2PHeartbeatResponse, ErrorCode>;
    auto query_client_status(const UUID& client_id)
        -> tl::expected<P2PClientStatus, ErrorCode>;

    auto get_all_segments()
        -> tl::expected<std::vector<std::string>, ErrorCode>;
    auto get_client_segments(const UUID& client_id)
        -> tl::expected<std::vector<std::string>, ErrorCode>;
    auto query_segments(const std::string& segment)
        -> tl::expected<std::pair<size_t, size_t>, ErrorCode>;
    auto query_segment(const UUID& client_id, const UUID& segment_id)
        -> tl::expected<P2PSegment, ErrorCode>;
    auto query_ip(const UUID& client_id)
        -> tl::expected<std::vector<std::string>, ErrorCode>;

    auto get_client(const UUID& client_id) -> std::shared_ptr<P2PClientMeta>;
    auto get_all_clients() -> std::vector<std::shared_ptr<P2PClientMeta>>;
    // Return owning client handles in strategy order, with the map unlocked.
    auto get_client_snapshot(P2PClientSelectionStrategy strategy) const
        -> tl::expected<std::vector<std::shared_ptr<P2PClientMeta>>, ErrorCode>;

    auto get_client_id_by_segment_name(const std::string& segment_name)
        -> tl::expected<UUID, ErrorCode>;

    using ClientVisitor = std::function<tl::expected<bool, ErrorCode>(
        const std::shared_ptr<P2PClientMeta>& client)>;
    auto for_each_client(P2PClientSelectionStrategy strategy,
                         const ClientVisitor& visitor)
        -> tl::expected<void, ErrorCode>;

    using SegmentRemovalCallback =
        std::function<void(const P2PRouteLocation& location)>;
    void set_segment_removal_callback(SegmentRemovalCallback cb);

    // Set before start(). Called once on a transition to CRASHED, before the
    // monitor recycles metadata, while clients_mutex_ is held shared. The
    // callback must not reenter P2PClientManager or wait for remote
    // persistence; this ordering ensures cleanup happens before ID reuse.
    using ClientCrashedCallback = std::function<void(const UUID& client_id)>;
    void set_client_crashed_callback(ClientCrashedCallback cb);

   private:
    friend class P2PRecordOpLogTestPeer;

    static constexpr uint64_t CLIENT_MONITOR_SLEEP_MS = 1000;

    void client_monitor_func_();
    HeartbeatTaskResult process_task_(
        const std::shared_ptr<P2PClientMeta>& client,
        const HeartbeatTask& task);
    auto build_client_list_(P2PClientSelectionStrategy strategy) const
        -> std::optional<std::vector<std::shared_ptr<P2PClientMeta>>>;

    mutable SharedMutex clients_mutex_;
    std::unordered_map<UUID, std::shared_ptr<P2PClientMeta>, boost::hash<UUID>>
        client_metas_ GUARDED_BY(clients_mutex_);
    std::jthread client_monitor_thread_;
    const int64_t disconnect_timeout_sec_;
    const int64_t crash_timeout_sec_;
    const ViewVersionId view_version_;
    SegmentRemovalCallback segment_removal_cb_;
    ClientCrashedCallback client_crashed_cb_;
};

}  // namespace mooncake
