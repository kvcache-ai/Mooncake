#pragma once

#ifdef STORE_USE_REDIS

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <thread>

#include <hiredis/hiredis.h>
#include "ha/redis_util.h"
#include "common/types.h"

namespace mooncake {

class RedisElectionHelperTestPeer;

/**
 * @brief Redis helper for leader election, mirroring EtcdHelper's election
 * role.
 *
 * Uses Lua scripts for atomic election and lease renewal, and Pub/Sub with
 * fallback polling for watching leader key expiration.
 *
 * Only uses standard Redis commands + Lua scripts.
 *
 * Thread safety: election_ctx_ is shared between keep_leader (background
 * thread) and get_master_view (called from any thread). All accesses to
 * election_ctx_ are serialized via election_mutex_. subscribe_ctx_ is
 * serialized via subscribe_mutex_; polling connections are thread-local.
 */
class RedisElectionHelper {
   public:
    using ShouldElect = std::function<bool()>;

    RedisElectionHelper(const std::string& cluster_id,
                        const std::string& redis_endpoint,
                        const std::string& password = "", int db_index = 0,
                        int ttl_sec = 4, int heartbeat_interval_sec = 1,
                        const std::string& username = "",
                        const std::string& instance_id = "");
    ~RedisElectionHelper();

    RedisElectionHelper(const RedisElectionHelper&) = delete;
    RedisElectionHelper& operator=(const RedisElectionHelper&) = delete;

    /**
     * @brief Connect to Redis. Must be called before ElectLeader.
     * @return ErrorCode::OK on success.
     */
    ErrorCode connect();

    /**
     * @brief Elect self as leader. Blocks until this node wins election.
     *        Same semantics as P2PMasterView::elect_leader.
     * @param master_address The address to register as leader.
     * @param version Output: epoch (monotonic version) from INCR.
     * @param lease_id Output: opaque lease identifier (local counter).
     */
    void elect_leader(const std::string& master_address, ViewVersionId& version,
                      int& lease_id);

    /**
     * @brief Optional check called immediately before each Redis election
     *        attempt. Returning false skips the Redis CAS and retries later.
     */
    void set_should_elect(ShouldElect should_elect);

    /**
     * @brief Keep leadership by periodically renewing TTL. Blocks until
     *        leadership is lost (key no longer ours, or connection error).
     * @param lease_id The lease ID returned by ElectLeader.
     */
    void keep_leader(int lease_id);

    /**
     * @brief Cancel the keep-alive loop. For graceful shutdown.
     */
    void cancel_keep_alive();

    /**
     * @brief Cancel any in-progress ElectLeader/watch_leader_ call.
     */
    void cancel_election();

    /** Cancel blocking operations and wait until they have exited. */
    void shutdown();

    /**
     * @brief Release our current Redis leadership.
     *
     * Call after stopping primary writes and joining the keep-alive thread.
     * Deletes only our leader value and wakes waiting candidates. Ownership
     * is validated before deletion, so a replacement view is never removed.
     */
    ErrorCode release_leader();

    /**
     * @brief Get current leader's address and version from Redis.
     * @param master_address Output: leader address.
     * @param version Output: leader epoch.
     * @return ErrorCode::OK on success, error if key not found or Redis error.
     */
    ErrorCode get_master_view(std::string& master_address,
                              ViewVersionId& version);

    // === Serialization (public for testability) ===

    /**
     * @brief Serialize leader value as JSON.
     */
    static std::string serialize_leader_value(const std::string& address,
                                              ViewVersionId epoch, int ttl_sec);

    /**
     * @brief Parse leader value from JSON. Returns false on parse failure.
     */
    static bool parse_leader_value(const std::string& json,
                                   std::string& out_address,
                                   ViewVersionId& out_epoch);

   private:
    friend class RedisElectionHelperTestPeer;

    // === Internal helpers ===

    enum class ElectionAttemptResult { ELECTED, CONTENDED, ERROR };

    /**
     * @brief Atomically try to elect self once and return the outcome.
     *        Caller must hold election_mutex_.
     */
    ElectionAttemptResult try_elect_once_(const std::string& master_address,
                                          ViewVersionId& out_epoch,
                                          std::string& existing_value);

    /**
     * @brief Watch leader key until it expires (replaces etcd
     * WatchUntilDeleted). Uses SUBSCRIBE for fast notification + fallback
     * polling.
     */
    void watch_leader_();

    /**
     * @brief Fast-path watch: SUBSCRIBE to leader event channel, with a
     *        polling thread as backup. Returns true if subscribe succeeded
     *        and the watch completed, false if subscribe failed (caller
     *        should fall back to pure polling).
     */
    bool watch_leader_subscribe_();

    /**
     * @brief Slow-path watch: pure polling via a separate connection.
     *        Blocks until the leader key expires or cancel is requested.
     */
    void watch_leader_polling_();

    // True only when a successful GET confirms the key is absent. The caller
    // owns ctx and retries on its normal, cancellable polling interval.
    bool poll_leader_once_(redisContext*& ctx);

    /** Publish a best-effort wake-up after an ownership change. */
    void publish_leader_event_(const std::string& event);

    /**
     * @brief reconnect_ a broken redisContext.
     *        Caller must hold election_mutex_ if reconnecting election_ctx_.
     */
    bool reconnect_(redisContext*& ctx);

    /** Caller must hold subscribe_mutex_. */
    bool reconnect_subscribe_locked_(bool record_metric = true);

    bool begin_blocking_operation_();
    bool begin_keep_alive_operation_();
    void end_blocking_operation_();
    void end_keep_alive_operation_();
    bool wait_for_election_cancellation_(std::chrono::milliseconds timeout);
    bool wait_for_keep_alive_cancellation_(std::chrono::milliseconds timeout);

    /**
     * @brief Create a new authenticated connection to Redis.
     *        Used internally by Connect and for the polling connection.
     */
    redisContext* create_connection_();

    // === Redis key naming ===

    std::string master_view_key_;       // mooncake:{cid}:master_view
    std::string master_epoch_key_;      // mooncake:{cid}:master_epoch
    std::string leader_event_channel_;  // mooncake:{cid}:leader_event

    // === Connection state ===

    std::string redis_endpoint_;
    std::string username_;
    std::string password_;
    int db_index_;
    redisContext* election_ctx_ =
        nullptr;  // For election + keepalive + GetMasterView
    redisContext* subscribe_ctx_ =
        nullptr;  // Dedicated connection for SUBSCRIBE (single-threaded)

    // Locking policy:
    // - Keep the Redis context locks separate because SUBSCRIBE may block for
    //   a long time and must not stall election commands.
    // - operation_mutex_ coordinates Connect/Shutdown with blocking-operation
    //   lifetimes. When locks are nested, acquire it before a context lock.
    // - cancel_mutex_ is only for cancellation waits and is never nested with
    //   a context lock.
    // These control-plane paths are low frequency; revisit the split only if
    // profiling shows contention or the connection ownership model changes.
    mutable std::mutex election_mutex_;   // Protects election_ctx_ access
    mutable std::mutex subscribe_mutex_;  // Protects subscribe_ctx_ access

    // === Configuration ===

    int ttl_sec_ = 4;                 // redis_master_view_ttl_sec
    int heartbeat_interval_sec_ = 1;  // KeepLeader renewal interval
    std::string instance_id_;         // Stable Redis master instance ID
    ShouldElect should_elect_;
    int connect_timeout_ms_ = 5000;
    int command_timeout_ms_ = 3000;

    // === Runtime state ===

    std::string our_value_;  // JSON value we wrote, for Lua lease renewal
    std::string cluster_id_;
    std::atomic<bool> keep_alive_running_{false};
    std::atomic<bool> cancel_keep_alive_{false};  // Cancel KeepLeader only
    std::atomic<bool> cancel_election_{
        false};  // Cancel ElectLeader/WatchLeader
    std::atomic<int> next_lease_id_{
        1};  // Local monotonic counter for lease IDs

    std::mutex cancel_mutex_;
    std::condition_variable cancel_cv_;
    std::mutex operation_mutex_;
    std::condition_variable operation_cv_;
    size_t active_blocking_operations_{0};
    bool keep_alive_operation_active_{false};
    bool shutting_down_{false};
};

}  // namespace mooncake

#endif  // STORE_USE_REDIS
