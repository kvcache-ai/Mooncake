#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "ha/oplog/oplog_change_notifier.h"
#include "ha/oplog/oplog_manager.h"
#include "ha/standby_state_machine.h"
#include "common/types.h"

namespace mooncake {

// Forward declarations
class P2POpLogApplier;

// Callback type for state events
using ReplicatorStateCallback = std::function<void(StandbyEvent)>;

/**
 * @brief Replicate OpLog entries from a remote source and apply them locally.
 *
 * Delegates watch/notification to an OpLogChangeNotifier and applies
 * received entries via P2POpLogApplier. This class is a thin orchestration
 * layer; the actual watch implementation lives in OpLogChangeNotifier.
 */
class OpLogReplicator {
   public:
    /**
     * @brief Constructor
     * @param notifier Change notifier that delivers OpLog entries
     * @param applier OpLog applier to process entries
     */
    OpLogReplicator(OpLogChangeNotifier* notifier, P2POpLogApplier* applier);

    ~OpLogReplicator();

    /**
     * @brief Start replication from the beginning.
     */
    void start();

    /**
     * @brief Start from a known last-applied sequence_id.
     */
    bool start_from_sequence_id(uint64_t start_seq_id);

    /**
     * @brief Stop replication.
     */
    void stop();

    /**
     * @brief Get the last processed sequence ID.
     */
    uint64_t get_last_processed_sequence_id() const;

    /**
     * @brief Set callback for state events.
     */
    void set_state_callback(ReplicatorStateCallback callback) {
        state_callback_ = std::move(callback);
    }

    /**
     * @brief Check if replication is healthy.
     */
    bool is_healthy() const;

   private:
    void advance_last_processed_sequence_id_(uint64_t sequence_id);
    void report_apply_failure_if_needed_();

    void notify_state_event_(StandbyEvent event) {
        if (state_callback_) {
            state_callback_(event);
        }
    }

    OpLogChangeNotifier* notifier_;
    P2POpLogApplier* applier_;
    std::atomic<uint64_t> last_processed_sequence_id_{0};
    std::atomic<bool> running_{false};
    std::atomic<bool> apply_failure_reported_{false};

    ReplicatorStateCallback state_callback_;
};

}  // namespace mooncake
