#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/reflection/user_reflect_macro.hpp>

#include "ha/oplog/p2p_standby_metadata_store.h"
#include "common/types.h"

namespace mooncake {

class P2PMasterService;
class P2PHotStandbyService;

inline constexpr uint32_t MAX_STANDBY_SNAPSHOT_CHUNK_SIZE = 4096;
inline constexpr size_t MAX_STANDBY_SNAPSHOT_SESSIONS = 16;

struct BeginStandbySnapshotRequest {
    std::string cluster_id;
    YLT_REFL(BeginStandbySnapshotRequest, cluster_id);
};

struct BeginStandbySnapshotResponse {
    int32_t error_code{ToInt(ErrorCode::OK)};
    std::string session_id;
    uint64_t baseline_sequence_id{0};
    uint64_t object_count{0};
    uint64_t client_count{0};
    YLT_REFL(BeginStandbySnapshotResponse, error_code, session_id,
             baseline_sequence_id, object_count, client_count);
};

struct StandbySnapshotChunkRequest {
    std::string session_id;
    uint64_t object_offset{0};
    uint64_t client_offset{0};
    uint32_t limit{256};
    YLT_REFL(StandbySnapshotChunkRequest, session_id, object_offset,
             client_offset, limit);
};

struct StandbySnapshotObjectRecord {
    std::string key;
    P2PStandbyRouteEntry route;
    YLT_REFL(StandbySnapshotObjectRecord, key, route);
};

struct StandbySnapshotClientRecord {
    UUID client_id{0, 0};
    P2PStandbyClientInfo info;
    YLT_REFL(StandbySnapshotClientRecord, client_id, info);
};

struct StandbySnapshotChunkResponse {
    int32_t error_code{ToInt(ErrorCode::OK)};
    uint64_t next_object_offset{0};
    uint64_t next_client_offset{0};
    bool done{false};
    std::vector<StandbySnapshotObjectRecord> objects;
    std::vector<StandbySnapshotClientRecord> clients;
    YLT_REFL(StandbySnapshotChunkResponse, error_code, next_object_offset,
             next_client_offset, done, objects, clients);
};

struct EndStandbySnapshotRequest {
    std::string session_id;
    YLT_REFL(EndStandbySnapshotRequest, session_id);
};

class P2PStandbySnapshotService {
   public:
    struct Source {
        std::function<std::string()> get_cluster_id;
        std::function<bool()> is_ready;
        std::function<uint64_t()> get_baseline_sequence_id;
        std::function<std::vector<std::string>()> list_object_keys;
        std::function<std::vector<UUID>()> list_client_ids;
        std::function<std::optional<P2PStandbyRouteEntry>(
            const std::string& key)>
            get_object_metadata;
        std::function<std::optional<P2PStandbyClientInfo>(
            const UUID& client_id)>
            get_client_info;
    };

    explicit P2PStandbySnapshotService(P2PHotStandbyService* standby);
    explicit P2PStandbySnapshotService(Source source);
    ~P2PStandbySnapshotService();

    P2PStandbySnapshotService(const P2PStandbySnapshotService&) = delete;
    P2PStandbySnapshotService& operator=(const P2PStandbySnapshotService&) =
        delete;

    BeginStandbySnapshotResponse begin_snapshot(
        const BeginStandbySnapshotRequest& request);
    StandbySnapshotChunkResponse get_snapshot_chunk(
        const StandbySnapshotChunkRequest& request);
    int32_t end_snapshot(const EndStandbySnapshotRequest& request);

   private:
    struct Session {
        uint64_t baseline_sequence_id{0};
        std::vector<std::string> object_keys;
        std::vector<UUID> client_ids;
        std::chrono::steady_clock::time_point last_access;
    };

    void cleanup_expired_sessions_locked_();
    void cleanup_loop_();

    Source source_;
    std::mutex mutex_;
    std::condition_variable cleanup_cv_;
    std::unordered_map<std::string, Session> sessions_;
    uint64_t next_session_id_{1};
    bool stopping_{false};
    std::thread cleanup_thread_;
};

P2PStandbySnapshotService::Source MakeP2PPrimarySnapshotSource(
    std::string cluster_id, P2PMasterService* master_service);
void RegisterP2PStandbySnapshotRpcHandlers(coro_rpc::coro_rpc_server& server,
                                           P2PStandbySnapshotService* service);

class P2PStandbySnapshotClient {
   public:
    ErrorCode bootstrap(const std::string& endpoint,
                        const std::string& cluster_id,
                        P2PStandbyMetadataStore* target,
                        uint64_t& baseline_sequence_id,
                        uint32_t chunk_size = 256);
};

#ifdef STORE_USE_REDIS
struct RedisMasterRegistryEntry {
    std::string instance_id;
    std::string master_endpoint;
    std::string snapshot_endpoint;
    std::string role;
    bool snapshot_ready{false};
    uint64_t applied_sequence_id{0};
};

class RedisMasterRegistry {
   public:
    RedisMasterRegistry(std::string cluster_id, std::string redis_endpoint,
                        std::string username, std::string password,
                        int db_index);

    ErrorCode refresh(const RedisMasterRegistryEntry& entry);
    ErrorCode remove(const std::string& instance_id);
    ErrorCode discover_alive(std::chrono::seconds ttl,
                             std::vector<RedisMasterRegistryEntry>& entries);

   private:
    std::string heartbeat_key_;
    std::string metadata_key_;
    std::string redis_endpoint_;
    std::string username_;
    std::string password_;
    int db_index_{0};
};

class RedisMasterRegistryHeartbeat {
   public:
    RedisMasterRegistryHeartbeat(
        std::unique_ptr<RedisMasterRegistry> registry,
        RedisMasterRegistryEntry entry,
        std::chrono::seconds interval = std::chrono::seconds(2));
    ~RedisMasterRegistryHeartbeat();

    ErrorCode start();
    void update_role(std::string role, bool snapshot_ready);
    void set_standby_providers(
        std::function<uint64_t()> applied_sequence_provider,
        std::function<bool()> snapshot_ready_provider);
    void set_applied_sequence_provider(std::function<uint64_t()> provider);
    void set_snapshot_ready_provider(std::function<bool()> provider);
    void clear_standby_providers();
    void stop();

   private:
    void run_();

    std::unique_ptr<RedisMasterRegistry> registry_;
    RedisMasterRegistryEntry entry_;
    std::chrono::seconds interval_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::thread thread_;
    std::function<uint64_t()> applied_sequence_provider_;
    std::function<bool()> snapshot_ready_provider_;
    size_t provider_in_flight_{0};
    bool refresh_requested_{false};
    bool stopping_{false};
};
#endif

}  // namespace mooncake
