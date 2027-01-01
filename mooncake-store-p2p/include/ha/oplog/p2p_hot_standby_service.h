// mooncake-store/include/ha/oplog/p2p_hot_standby_service.h
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "ha/oplog/oplog_replicator.h"
#include "ha/oplog/oplog_store_factory.h"
#include "ha/oplog/p2p_oplog_applier.h"
#include "ha/oplog/p2p_standby_metadata_store.h"
#include "ha/oplog/p2p_standby_snapshot_service.h"
#include "ha/standby_state_machine.h"
#include "common/types.h"

namespace mooncake {

struct P2PHotStandbyConfig {
    std::string cluster_id;
    OpLogStoreType oplog_store_type{DEFAULT_OP_LOG_STORE_TYPE};
    std::string oplog_store_root_dir{DEFAULT_OP_LOG_ROOT_DIR};
    std::string redis_endpoint;
    std::string redis_username;
    std::string redis_password;
    int redis_db_index{0};
    int oplog_poll_interval_ms{DEFAULT_OP_LOG_POLL_INTERVAL_MS};
    size_t oplog_pending_max_entries{1000};
    size_t oplog_poll_batch_size{1000};
    int reconnect_initial_backoff_ms{100};
    int reconnect_max_backoff_ms{5000};
    uint16_t snapshot_service_port{0};
    std::string master_instance_id;
    std::string local_master_endpoint;
    std::string local_snapshot_endpoint;
    std::vector<std::string> snapshot_source_endpoints;
    uint32_t snapshot_chunk_size{256};
    int master_registry_ttl_sec{10};
};

struct P2PStandbySyncStatus {
    uint64_t applied_seq_id{0};
    uint64_t primary_seq_id{0};
    bool primary_seq_id_known{false};
    uint64_t lag_entries{0};
    bool is_connected{false};
    bool apply_healthy{true};
    uint64_t failed_sequence_id{0};
    int failed_op_type{-1};
    std::string failure_reason;
    StandbyState state{StandbyState::STOPPED};
    std::chrono::milliseconds time_in_state{0};
};

#ifdef STORE_USE_REDIS
struct P2PSnapshotSourceSelection {
    std::vector<std::string> endpoints;
    bool used_primary_fallback{false};
    size_t alive_count{0};
    size_t qualified_standby_count{0};
    size_t primary_fallback_count{0};
    size_t excluded_count{0};
    // Exclusion reasons are mutually exclusive.
    size_t excluded_self_count{0};
    size_t excluded_unavailable_count{0};
    size_t excluded_stale_count{0};
    size_t excluded_primary_not_used_count{0};
    size_t excluded_role_count{0};
};

P2PSnapshotSourceSelection SelectP2PSnapshotSources(
    std::vector<RedisMasterRegistryEntry> masters,
    const std::string& self_instance_id,
    const std::string& self_master_endpoint,
    const std::string& self_snapshot_endpoint, uint64_t trimmed_sequence_id);
#endif

namespace test {
struct P2PHotStandbyServiceTestAccess;
}  // namespace test

// NOTE: P2PHotStandbyService intentionally does not inherit from the
// centralized HotStandbyService. The centralized service owns centralized
// metadata/apply/export semantics, while P2P promotion needs
// P2PStandbyMetadataStore, P2POpLogApplier, and an export shape that includes
// clients, segments, and route locations. This class reuses the shared
// lower-level components (StandbyStateMachine, OpLogStoreFactory,
// OpLogChangeNotifier, and OpLogReplicator) and keeps only the orchestration
// layer P2P-specific.
class P2PHotStandbyService {
   public:
    using ReaderStoreFactory = std::function<std::unique_ptr<OpLogStore>()>;

    explicit P2PHotStandbyService(P2PHotStandbyConfig config,
                                  ReaderStoreFactory reader_store_factory = {});
    ~P2PHotStandbyService();

    P2PHotStandbyService(const P2PHotStandbyService&) = delete;
    P2PHotStandbyService& operator=(const P2PHotStandbyService&) = delete;

    ErrorCode start(uint64_t baseline_sequence_id = 0,
                    std::optional<P2PStandbyMetadataStore::ExportedMetadata>
                        initial_metadata = std::nullopt);
    void stop();
    // TODO(P2P HA): Expose force promotion only through an explicit operator
    // CLI/RPC that reports the failed sequence/type/reason and requires
    // confirmation. The supervisor must not enable it automatically.
    ErrorCode promote(bool force = false);

    P2PStandbySyncStatus get_sync_status() const;
    bool is_ready_for_promotion() const;
    uint64_t get_latest_applied_sequence_id() const;

    P2PStandbyMetadataStore::ExportedMetadata export_metadata() const;
    bool wait_for_applied_sequence(
        uint64_t sequence_id,
        std::chrono::milliseconds timeout = std::chrono::seconds(5)) const;

    StandbyState get_state() const { return state_machine_.get_state(); }
    P2PStandbyMetadataStore* get_metadata_store() const {
        return metadata_store_.get();
    }
    const std::string& get_cluster_id() const { return config_.cluster_id; }
    // Metadata readiness is also used by in-process snapshot sources.
    bool is_ready_for_snapshot() const;
    // External advertisement additionally requires a started RPC server.
    bool can_serve_snapshot() const;

   private:
    friend struct mooncake::test::P2PHotStandbyServiceTestAccess;

    ErrorCode start_oplog_following_locked_(
        uint64_t baseline_sequence_id,
        std::unique_ptr<OpLogStore> prepared_reader_store = nullptr);
    std::unique_ptr<OpLogStore> create_reader_store_() const;
    void reset_oplog_following_locked_();
    ErrorCode final_catch_up_for_promotion_locked_(
        uint64_t current_applied_seq_id);
    uint64_t get_local_last_applied_sequence_id_locked_() const;
    void on_watcher_event_(StandbyEvent event);
    void start_recovery_worker_();
    void stop_recovery_worker_();
    void request_recovery_();
    void recovery_loop_();
    ErrorCode bootstrap_from_snapshot_sources_(
        uint64_t& baseline_sequence_id,
        const std::vector<std::string>& discovered_endpoints = {});
    ErrorCode resync_from_snapshot_locked_();
    ErrorCode get_latest_op_log_sequence_id_(uint64_t& sequence_id) const;
    bool wait_for_applied_sequence_locked_(
        uint64_t sequence_id,
        std::chrono::milliseconds timeout = std::chrono::seconds(30),
        bool stop_on_snapshot_resync = false) const;
    ErrorCode start_snapshot_server_();
    void stop_snapshot_server_();
    std::vector<std::string> discover_snapshot_sources_() const;

    P2PHotStandbyConfig config_;
    ReaderStoreFactory reader_store_factory_;

    std::unique_ptr<P2PStandbyMetadataStore> metadata_store_;
    std::unique_ptr<P2POpLogApplier> oplog_applier_;
    std::shared_ptr<OpLogStore> watcher_oplog_store_;
    std::unique_ptr<OpLogChangeNotifier> oplog_change_notifier_;
    std::unique_ptr<OpLogReplicator> oplog_replicator_;

    StandbyStateMachine state_machine_;
    // Serializes start(), stop(), and promote().
    std::mutex lifecycle_mutex_;
    mutable std::mutex mutex_;

    std::mutex recovery_mutex_;
    std::condition_variable recovery_cv_;
    std::thread recovery_thread_;
    bool recovery_requested_{false};
    // Writes still hold recovery_mutex_ to synchronize with CV waiters.
    std::atomic<bool> recovery_stopping_{false};
    std::atomic<bool> snapshot_resync_required_{false};

    std::unique_ptr<P2PStandbySnapshotService> snapshot_service_;
    std::unique_ptr<coro_rpc::coro_rpc_server> snapshot_server_;
    // stop_snapshot_server_ cannot hold mutex_ while joining snapshot handlers.
    // Publish availability separately so heartbeat readers never race the
    // pointer.
    std::atomic<bool> snapshot_server_running_{false};
};

}  // namespace mooncake
