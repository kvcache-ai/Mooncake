#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <mutex>
#include <string>
#include <vector>

namespace mooncake {

/**
 * @brief Standby service states
 *
 * State transition diagram:
 *
 *     ┌─────────┐
 *     │ STOPPED │◄───────────────────────────────────────┐
 *     └────┬────┘                                        │
 *          │ Start()                                     │ Stop()/Error
 *          ▼                                             │
 *     ┌─────────────┐                                    │
 *     │ CONNECTING  │                                    │
 *     └──────┬──────┘                                    │
 *            │ Connected                                 │
 *            ▼                              Connected    │
 *     ┌─────────────┐ Error/Disconnect ┌────────────┐    │
 *     │   SYNCING   │────────────────► │RECONNECTING│────┤
 *     └──────┬──────┘◄──────────────── └──────┬─────┘    │
 *            │ Sync complete               ▲  │          │
 *            ▼                             │  │Watch     │
 *     ┌─────────────┐  Watch broken/   ────┘  │healthy   │
 *     │  WATCHING   │── Disconnect            │          │
 *     └──────┬──────┘◄────────────────────────┘          │
 *            │         Max errors      ┌────────────┐    │
 *            │────────────────────────►│ RECOVERING │────┤
 *            │                         └────────────┘    │
 *            │ Promote()                                 │
 *            ▼                                           │
 *     ┌─────────────┐                                    │
 *     │  PROMOTING  │────────────────────────────────────┤
 *     └──────┬──────┘                                    │
 *            │ Success                                   │
 *            ▼                                           │
 *     ┌─────────────┐                                    │
 *     │  PROMOTED   │────────────────────────────────────┘
 *     └─────────────┘
 */
enum class StandbyState : uint8_t {
    // Initial state, service not started
    STOPPED = 0,

    // Connecting to etcd cluster
    CONNECTING = 1,

    // Initial sync: reading historical OpLog entries
    SYNCING = 2,

    // Normal operation: watching for new OpLog entries
    WATCHING = 3,

    // Recovering from error: re-syncing missed entries
    RECOVERING = 4,

    // Reconnecting after watch failure
    RECONNECTING = 5,

    // Promotion in progress: final catch-up before becoming Primary
    PROMOTING = 6,

    // Successfully promoted to Primary
    PROMOTED = 7,

    // Fatal error, cannot recover
    FAILED = 8,
};

/**
 * @brief Get human-readable state name
 */
inline const char* StandbyStateToString(StandbyState state) {
    switch (state) {
        case StandbyState::STOPPED:
            return "STOPPED";
        case StandbyState::CONNECTING:
            return "CONNECTING";
        case StandbyState::SYNCING:
            return "SYNCING";
        case StandbyState::WATCHING:
            return "WATCHING";
        case StandbyState::RECOVERING:
            return "RECOVERING";
        case StandbyState::RECONNECTING:
            return "RECONNECTING";
        case StandbyState::PROMOTING:
            return "PROMOTING";
        case StandbyState::PROMOTED:
            return "PROMOTED";
        case StandbyState::FAILED:
            return "FAILED";
        default:
            return "UNKNOWN";
    }
}

/**
 * @brief Events that trigger state transitions
 */
enum class StandbyEvent : uint8_t {
    // User/system actions
    START,          // Start() called
    STOP,           // Stop() called
    PROMOTE,        // Promote() called
    FORCE_PROMOTE,  // Operator-approved promotion from a degraded standby

    // Connection events
    CONNECTED,          // Successfully connected to etcd
    CONNECTION_FAILED,  // Failed to connect to etcd
    DISCONNECTED,       // Connection lost

    // Sync events
    SYNC_COMPLETE,  // Initial sync completed
    SYNC_FAILED,    // Sync failed

    // Watch events
    WATCH_HEALTHY,    // Watch is healthy and receiving events
    WATCH_BROKEN,     // Watch connection broken
    RESYNC_REQUIRED,  // OpLog history was trimmed; full bootstrap is required

    // Recovery events
    RECOVERY_SUCCESS,  // Successfully recovered from error
    RECOVERY_FAILED,   // Recovery failed

    // Promotion events
    PROMOTION_SUCCESS,  // Successfully promoted
    PROMOTION_FAILED,   // Promotion failed

    // Error events
    MAX_ERRORS_REACHED,  // Too many consecutive errors
    FATAL_ERROR,         // Unrecoverable error
};

inline const char* StandbyEventToString(StandbyEvent event) {
    switch (event) {
        case StandbyEvent::START:
            return "START";
        case StandbyEvent::STOP:
            return "STOP";
        case StandbyEvent::PROMOTE:
            return "PROMOTE";
        case StandbyEvent::FORCE_PROMOTE:
            return "FORCE_PROMOTE";
        case StandbyEvent::CONNECTED:
            return "CONNECTED";
        case StandbyEvent::CONNECTION_FAILED:
            return "CONNECTION_FAILED";
        case StandbyEvent::DISCONNECTED:
            return "DISCONNECTED";
        case StandbyEvent::SYNC_COMPLETE:
            return "SYNC_COMPLETE";
        case StandbyEvent::SYNC_FAILED:
            return "SYNC_FAILED";
        case StandbyEvent::WATCH_HEALTHY:
            return "WATCH_HEALTHY";
        case StandbyEvent::WATCH_BROKEN:
            return "WATCH_BROKEN";
        case StandbyEvent::RESYNC_REQUIRED:
            return "RESYNC_REQUIRED";
        case StandbyEvent::RECOVERY_SUCCESS:
            return "RECOVERY_SUCCESS";
        case StandbyEvent::RECOVERY_FAILED:
            return "RECOVERY_FAILED";
        case StandbyEvent::PROMOTION_SUCCESS:
            return "PROMOTION_SUCCESS";
        case StandbyEvent::PROMOTION_FAILED:
            return "PROMOTION_FAILED";
        case StandbyEvent::MAX_ERRORS_REACHED:
            return "MAX_ERRORS_REACHED";
        case StandbyEvent::FATAL_ERROR:
            return "FATAL_ERROR";
        default:
            return "UNKNOWN";
    }
}

/**
 * @brief State transition result
 */
struct StateTransitionResult {
    bool allowed{false};
    StandbyState old_state{StandbyState::STOPPED};
    StandbyState new_state{StandbyState::STOPPED};
    std::string reason;
};

/**
 * @brief Callback for state transition notifications
 */
using StateChangeCallback = std::function<void(
    StandbyState old_state, StandbyState new_state, StandbyEvent event)>;

/**
 * @brief Standby State Machine
 *
 * Thread-safe state machine for managing Standby service lifecycle.
 * All state transitions are explicit and logged.
 */
class StandbyStateMachine {
   public:
    StandbyStateMachine();

    /**
     * @brief Get current state (thread-safe)
     */
    StandbyState get_state() const {
        return current_state_.load(std::memory_order_acquire);
    }

    /**
     * @brief Check if in a specific state
     */
    bool is_in_state(StandbyState state) const { return get_state() == state; }

    /**
     * @brief Check if service is running (SYNCING, WATCHING, RECOVERING,
     * RECONNECTING, PROMOTING)
     */
    bool is_running() const {
        StandbyState s = get_state();
        return s == StandbyState::SYNCING || s == StandbyState::WATCHING ||
               s == StandbyState::RECOVERING ||
               s == StandbyState::RECONNECTING || s == StandbyState::PROMOTING;
    }

    /**
     * @brief Check if connected to etcd
     */
    bool is_connected() const {
        StandbyState s = get_state();
        return s == StandbyState::SYNCING || s == StandbyState::WATCHING ||
               s == StandbyState::RECOVERING || s == StandbyState::PROMOTING;
    }

    /**
     * @brief Check if watch is healthy
     */
    bool is_watch_healthy() const {
        return get_state() == StandbyState::WATCHING;
    }

    /**
     * @brief Check if ready for promotion
     */
    bool is_ready_for_promotion() const {
        return get_state() == StandbyState::WATCHING;
    }

    /**
     * @brief Process an event and perform state transition
     * @param event The event to process
     * @return Result indicating if transition was allowed and new state
     */
    StateTransitionResult process_event(StandbyEvent event);

    /**
     * @brief Register a callback for state change notifications
     */
    void register_callback(StateChangeCallback callback);

    /**
     * @brief State transition record for debugging
     */
    struct TransitionRecord {
        std::chrono::steady_clock::time_point timestamp;
        StandbyState from_state;
        StandbyState to_state;
        StandbyEvent event;
    };

    /**
     * @brief Get state transition history (for debugging)
     */
    std::vector<TransitionRecord> get_transition_history(
        size_t max_records = 100) const;

    /**
     * @brief Get time spent in current state
     */
    std::chrono::milliseconds get_time_in_current_state() const;

    /**
     * @brief Get consecutive error count
     */
    int get_consecutive_errors() const { return consecutive_errors_.load(); }

    /**
     * @brief Increment consecutive error count
     * @return New error count
     */
    int increment_errors();

    /**
     * @brief Reset consecutive error count
     */
    void reset_errors() { consecutive_errors_.store(0); }

    /**
     * @brief Get reconnect attempt count
     */
    int get_reconnect_count() const { return reconnect_count_.load(); }

    /**
     * @brief Increment reconnect count
     */
    void increment_reconnect_count() { reconnect_count_.fetch_add(1); }

    /**
     * @brief Reset reconnect count
     */
    void reset_reconnect_count() { reconnect_count_.store(0); }

    // Constants
    static constexpr int MAX_CONSECUTIVE_ERRORS = 10;
    static constexpr int MAX_RECONNECT_ATTEMPTS = 100;

   private:
    /**
     * @brief Check if a transition is valid and get new state
     */
    StateTransitionResult validate_transition_(StandbyState from,
                                               StandbyEvent event) const;

    /**
     * @brief Notify all registered callbacks
     */
    void notify_callbacks_(StandbyState old_state, StandbyState new_state,
                           StandbyEvent event);

    std::atomic<StandbyState> current_state_{StandbyState::STOPPED};
    std::atomic<int> consecutive_errors_{0};
    std::atomic<int> reconnect_count_{0};
    std::chrono::steady_clock::time_point state_enter_time_;

    mutable std::mutex mutex_;
    std::vector<StateChangeCallback> callbacks_;
    std::vector<TransitionRecord> transition_history_;

    static constexpr size_t MAX_HISTORY_SIZE = 1000;
};

}  // namespace mooncake
