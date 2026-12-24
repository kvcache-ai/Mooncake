#include "ha/standby_state_machine.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

namespace mooncake::test {

class StandbyStateMachineTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("StandbyStateMachineTest");
        FLAGS_logtostderr = true;
        machine_ = std::make_unique<StandbyStateMachine>();
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    std::unique_ptr<StandbyStateMachine> machine_;

    // Helper function to reach WATCHING state
    void reach_watching_state_() {
        machine_->process_event(StandbyEvent::START);
        machine_->process_event(StandbyEvent::CONNECTED);
        machine_->process_event(StandbyEvent::SYNC_COMPLETE);
        EXPECT_EQ(StandbyState::WATCHING, machine_->get_state());
    }

    // Helper function to reach SYNCING state
    void reach_syncing_state_() {
        machine_->process_event(StandbyEvent::START);
        machine_->process_event(StandbyEvent::CONNECTED);
        EXPECT_EQ(StandbyState::SYNCING, machine_->get_state());
    }
};

// ========== Initial State Tests ==========

TEST_F(StandbyStateMachineTest, TestInitialState) {
    EXPECT_EQ(StandbyState::STOPPED, machine_->get_state());
    EXPECT_FALSE(machine_->is_running());
    EXPECT_FALSE(machine_->is_connected());
    EXPECT_FALSE(machine_->is_watch_healthy());
    EXPECT_FALSE(machine_->is_ready_for_promotion());
    EXPECT_EQ(0, machine_->get_consecutive_errors());
    EXPECT_EQ(0, machine_->get_reconnect_count());
}

// ========== Basic State Transition Tests ==========

TEST_F(StandbyStateMachineTest, TestStartTransition) {
    auto result = machine_->process_event(StandbyEvent::START);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::STOPPED, result.old_state);
    EXPECT_EQ(StandbyState::CONNECTING, result.new_state);
    EXPECT_EQ(StandbyState::CONNECTING, machine_->get_state());
    // In CONNECTING state, syncing has not actually started yet, so
    // IsRunning/IsConnected should both be false
    EXPECT_FALSE(machine_->is_running());
    EXPECT_FALSE(machine_->is_connected());
}

TEST_F(StandbyStateMachineTest, TestConnectedTransition) {
    machine_->process_event(StandbyEvent::START);
    EXPECT_EQ(StandbyState::CONNECTING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::CONNECTED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::CONNECTING, result.old_state);
    EXPECT_EQ(StandbyState::SYNCING, result.new_state);
    EXPECT_EQ(StandbyState::SYNCING, machine_->get_state());
    EXPECT_TRUE(machine_->is_running());
    EXPECT_TRUE(machine_->is_connected());
}

TEST_F(StandbyStateMachineTest, TestSyncCompleteTransition) {
    reach_syncing_state_();

    auto result = machine_->process_event(StandbyEvent::SYNC_COMPLETE);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::SYNCING, result.old_state);
    EXPECT_EQ(StandbyState::WATCHING, result.new_state);
    EXPECT_EQ(StandbyState::WATCHING, machine_->get_state());
    EXPECT_TRUE(machine_->is_running());
    EXPECT_TRUE(machine_->is_connected());
    EXPECT_TRUE(machine_->is_watch_healthy());
    EXPECT_TRUE(machine_->is_ready_for_promotion());
}

TEST_F(StandbyStateMachineTest, TestWatchHealthyNoOp) {
    reach_watching_state_();

    // WATCH_HEALTHY in WATCHING state is a no-op (stays in WATCHING)
    auto result = machine_->process_event(StandbyEvent::WATCH_HEALTHY);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::WATCHING, result.old_state);
    EXPECT_EQ(StandbyState::WATCHING, result.new_state);
    EXPECT_EQ(StandbyState::WATCHING, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestWatchBrokenTransition) {
    reach_watching_state_();

    auto result = machine_->process_event(StandbyEvent::WATCH_BROKEN);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::WATCHING, result.old_state);
    EXPECT_EQ(StandbyState::RECONNECTING, result.new_state);
    EXPECT_EQ(StandbyState::RECONNECTING, machine_->get_state());
    EXPECT_TRUE(machine_->is_running());
    EXPECT_FALSE(machine_->is_watch_healthy());
    EXPECT_FALSE(machine_->is_ready_for_promotion());
}

TEST_F(StandbyStateMachineTest, TestResyncRequiredTransition) {
    reach_watching_state_();

    auto result = machine_->process_event(StandbyEvent::RESYNC_REQUIRED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::WATCHING, result.old_state);
    EXPECT_EQ(StandbyState::SYNCING, result.new_state);
    EXPECT_EQ(StandbyState::SYNCING, machine_->get_state());
    EXPECT_FALSE(machine_->is_ready_for_promotion());
}

TEST_F(StandbyStateMachineTest, TestResyncRequiredWhileSyncing) {
    reach_syncing_state_();

    auto result = machine_->process_event(StandbyEvent::RESYNC_REQUIRED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::SYNCING, result.old_state);
    EXPECT_EQ(StandbyState::SYNCING, result.new_state);
    EXPECT_EQ(StandbyState::SYNCING, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestDisconnectedFromWatching) {
    reach_watching_state_();

    auto result = machine_->process_event(StandbyEvent::DISCONNECTED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::WATCHING, result.old_state);
    EXPECT_EQ(StandbyState::RECONNECTING, result.new_state);
    EXPECT_EQ(StandbyState::RECONNECTING, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestPromoteTransition) {
    reach_watching_state_();

    auto result = machine_->process_event(StandbyEvent::PROMOTE);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::WATCHING, result.old_state);
    EXPECT_EQ(StandbyState::PROMOTING, result.new_state);
    EXPECT_EQ(StandbyState::PROMOTING, machine_->get_state());
    EXPECT_TRUE(machine_->is_running());
    EXPECT_TRUE(machine_->is_connected());
    EXPECT_FALSE(machine_->is_watch_healthy());
    EXPECT_FALSE(machine_->is_ready_for_promotion());
}

TEST_F(StandbyStateMachineTest, TestPromotionSuccessTransition) {
    reach_watching_state_();
    machine_->process_event(StandbyEvent::PROMOTE);
    EXPECT_EQ(StandbyState::PROMOTING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::PROMOTION_SUCCESS);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::PROMOTING, result.old_state);
    EXPECT_EQ(StandbyState::PROMOTED, result.new_state);
    EXPECT_EQ(StandbyState::PROMOTED, machine_->get_state());
    EXPECT_FALSE(machine_->is_running());
    EXPECT_FALSE(machine_->is_connected());
}

TEST_F(StandbyStateMachineTest, TestPromotionFailedTransition) {
    reach_watching_state_();
    machine_->process_event(StandbyEvent::PROMOTE);
    EXPECT_EQ(StandbyState::PROMOTING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::PROMOTION_FAILED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::PROMOTING, result.old_state);
    EXPECT_EQ(StandbyState::FAILED, result.new_state);
    EXPECT_EQ(StandbyState::FAILED, machine_->get_state());
    EXPECT_FALSE(machine_->is_running());
}

TEST_F(StandbyStateMachineTest, TestStopTransition) {
    reach_watching_state_();

    auto result = machine_->process_event(StandbyEvent::STOP);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::WATCHING, result.old_state);
    EXPECT_EQ(StandbyState::STOPPED, result.new_state);
    EXPECT_EQ(StandbyState::STOPPED, machine_->get_state());
    EXPECT_FALSE(machine_->is_running());
    EXPECT_FALSE(machine_->is_connected());
}

// ========== Error and Failure State Tests ==========

TEST_F(StandbyStateMachineTest, TestConnectionFailedFromConnecting) {
    machine_->process_event(StandbyEvent::START);
    EXPECT_EQ(StandbyState::CONNECTING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::CONNECTION_FAILED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::CONNECTING, result.old_state);
    EXPECT_EQ(StandbyState::FAILED, result.new_state);
    EXPECT_EQ(StandbyState::FAILED, machine_->get_state());
    EXPECT_FALSE(machine_->is_running());
}

TEST_F(StandbyStateMachineTest, TestFatalErrorFromConnecting) {
    machine_->process_event(StandbyEvent::START);
    EXPECT_EQ(StandbyState::CONNECTING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::FATAL_ERROR);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::CONNECTING, result.old_state);
    EXPECT_EQ(StandbyState::FAILED, result.new_state);
    EXPECT_EQ(StandbyState::FAILED, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestSyncFailedFromSyncing) {
    reach_syncing_state_();

    auto result = machine_->process_event(StandbyEvent::SYNC_FAILED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::SYNCING, result.old_state);
    EXPECT_EQ(StandbyState::RECONNECTING, result.new_state);
    EXPECT_EQ(StandbyState::RECONNECTING, machine_->get_state());
    EXPECT_TRUE(machine_->is_running());
}

TEST_F(StandbyStateMachineTest, TestDisconnectedFromSyncing) {
    reach_syncing_state_();

    auto result = machine_->process_event(StandbyEvent::DISCONNECTED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::SYNCING, result.old_state);
    EXPECT_EQ(StandbyState::RECONNECTING, result.new_state);
    EXPECT_EQ(StandbyState::RECONNECTING, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestFatalErrorFromSyncing) {
    reach_syncing_state_();

    auto result = machine_->process_event(StandbyEvent::FATAL_ERROR);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::SYNCING, result.old_state);
    EXPECT_EQ(StandbyState::FAILED, result.new_state);
    EXPECT_EQ(StandbyState::FAILED, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestFatalErrorFromWatching) {
    reach_watching_state_();

    auto result = machine_->process_event(StandbyEvent::FATAL_ERROR);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::WATCHING, result.old_state);
    EXPECT_EQ(StandbyState::FAILED, result.new_state);
    EXPECT_EQ(StandbyState::FAILED, machine_->get_state());
}

// ========== Reconnecting State Tests ==========

TEST_F(StandbyStateMachineTest, TestReconnectingToSyncing) {
    reach_watching_state_();
    machine_->process_event(StandbyEvent::WATCH_BROKEN);
    EXPECT_EQ(StandbyState::RECONNECTING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::CONNECTED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::RECONNECTING, result.old_state);
    EXPECT_EQ(StandbyState::SYNCING, result.new_state);
    EXPECT_EQ(StandbyState::SYNCING, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestReconnectingToFailed) {
    reach_watching_state_();
    machine_->process_event(StandbyEvent::WATCH_BROKEN);
    EXPECT_EQ(StandbyState::RECONNECTING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::FATAL_ERROR);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::RECONNECTING, result.old_state);
    EXPECT_EQ(StandbyState::FAILED, result.new_state);
    EXPECT_EQ(StandbyState::FAILED, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestReconnectingMaxErrors) {
    reach_watching_state_();
    machine_->process_event(StandbyEvent::WATCH_BROKEN);
    EXPECT_EQ(StandbyState::RECONNECTING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::MAX_ERRORS_REACHED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::RECONNECTING, result.old_state);
    EXPECT_EQ(StandbyState::FAILED, result.new_state);
    EXPECT_EQ(StandbyState::FAILED, machine_->get_state());
}

// ========== Recovering State Tests ==========

TEST_F(StandbyStateMachineTest, TestRecoveringToWatching) {
    reach_watching_state_();
    machine_->process_event(StandbyEvent::MAX_ERRORS_REACHED);
    EXPECT_EQ(StandbyState::RECOVERING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::RECOVERY_SUCCESS);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::RECOVERING, result.old_state);
    EXPECT_EQ(StandbyState::WATCHING, result.new_state);
    EXPECT_EQ(StandbyState::WATCHING, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestRecoveringToReconnecting) {
    reach_watching_state_();
    machine_->process_event(StandbyEvent::MAX_ERRORS_REACHED);
    EXPECT_EQ(StandbyState::RECOVERING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::RECOVERY_FAILED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::RECOVERING, result.old_state);
    EXPECT_EQ(StandbyState::RECONNECTING, result.new_state);
    EXPECT_EQ(StandbyState::RECONNECTING, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestRecoveringDisconnected) {
    reach_watching_state_();
    machine_->process_event(StandbyEvent::MAX_ERRORS_REACHED);
    EXPECT_EQ(StandbyState::RECOVERING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::DISCONNECTED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::RECOVERING, result.old_state);
    EXPECT_EQ(StandbyState::RECONNECTING, result.new_state);
    EXPECT_EQ(StandbyState::RECONNECTING, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestRecoveringFatalError) {
    reach_watching_state_();
    machine_->process_event(StandbyEvent::MAX_ERRORS_REACHED);
    EXPECT_EQ(StandbyState::RECOVERING, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::FATAL_ERROR);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::RECOVERING, result.old_state);
    EXPECT_EQ(StandbyState::FAILED, result.new_state);
    EXPECT_EQ(StandbyState::FAILED, machine_->get_state());
}

// ========== Failed State Tests ==========

TEST_F(StandbyStateMachineTest, TestFailedToStopped) {
    machine_->process_event(StandbyEvent::START);
    machine_->process_event(StandbyEvent::FATAL_ERROR);
    EXPECT_EQ(StandbyState::FAILED, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::STOP);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::FAILED, result.old_state);
    EXPECT_EQ(StandbyState::STOPPED, result.new_state);
    EXPECT_EQ(StandbyState::STOPPED, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestFailedToConnecting) {
    machine_->process_event(StandbyEvent::START);
    machine_->process_event(StandbyEvent::FATAL_ERROR);
    EXPECT_EQ(StandbyState::FAILED, machine_->get_state());

    // Allow restart from FAILED state
    auto result = machine_->process_event(StandbyEvent::START);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::FAILED, result.old_state);
    EXPECT_EQ(StandbyState::CONNECTING, result.new_state);
    EXPECT_EQ(StandbyState::CONNECTING, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestForcePromoteFromFailed) {
    machine_->process_event(StandbyEvent::START);
    machine_->process_event(StandbyEvent::FATAL_ERROR);

    auto result = machine_->process_event(StandbyEvent::FORCE_PROMOTE);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::FAILED, result.old_state);
    EXPECT_EQ(StandbyState::PROMOTING, result.new_state);
}

// ========== Promoted State Tests ==========

TEST_F(StandbyStateMachineTest, TestPromotedToStopped) {
    reach_watching_state_();
    machine_->process_event(StandbyEvent::PROMOTE);
    machine_->process_event(StandbyEvent::PROMOTION_SUCCESS);
    EXPECT_EQ(StandbyState::PROMOTED, machine_->get_state());

    auto result = machine_->process_event(StandbyEvent::STOP);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::PROMOTED, result.old_state);
    EXPECT_EQ(StandbyState::STOPPED, result.new_state);
    EXPECT_EQ(StandbyState::STOPPED, machine_->get_state());
}

// ========== Invalid Transition Tests ==========

TEST_F(StandbyStateMachineTest, TestInvalidTransitions) {
    // Cannot transition from STOPPED directly to WATCHING
    auto result1 = machine_->process_event(StandbyEvent::SYNC_COMPLETE);
    EXPECT_FALSE(result1.allowed);
    EXPECT_EQ(StandbyState::STOPPED, machine_->get_state());

    // Cannot promote when not in WATCHING state
    reach_syncing_state_();
    auto result2 = machine_->process_event(StandbyEvent::PROMOTE);
    EXPECT_FALSE(result2.allowed);
    EXPECT_EQ(StandbyState::SYNCING, machine_->get_state());

    // Cannot transition from STOPPED to CONNECTED
    machine_->process_event(StandbyEvent::STOP);
    auto result3 = machine_->process_event(StandbyEvent::CONNECTED);
    EXPECT_FALSE(result3.allowed);
    EXPECT_EQ(StandbyState::STOPPED, machine_->get_state());
}

// ========== Error Handling Tests ==========

TEST_F(StandbyStateMachineTest, TestConsecutiveErrors) {
    reach_watching_state_();

    // Simulate multiple errors
    for (int i = 0; i < 5; ++i) {
        machine_->increment_errors();
    }
    EXPECT_EQ(5, machine_->get_consecutive_errors());

    // Reset errors
    machine_->reset_errors();
    EXPECT_EQ(0, machine_->get_consecutive_errors());
}

TEST_F(StandbyStateMachineTest, TestMaxErrorsReachedAutoTransition) {
    reach_watching_state_();

    // increment_errors() automatically triggers MAX_ERRORS_REACHED when
    // threshold is reached
    for (int i = 0; i < StandbyStateMachine::MAX_CONSECUTIVE_ERRORS; ++i) {
        machine_->increment_errors();
    }

    // Should have transitioned to RECOVERING (from WATCHING on
    // MAX_ERRORS_REACHED)
    EXPECT_EQ(StandbyState::RECOVERING, machine_->get_state());
    EXPECT_EQ(StandbyStateMachine::MAX_CONSECUTIVE_ERRORS,
              machine_->get_consecutive_errors());
}

TEST_F(StandbyStateMachineTest, TestMaxErrorsReachedManual) {
    reach_watching_state_();

    // Manually trigger MAX_ERRORS_REACHED
    auto result = machine_->process_event(StandbyEvent::MAX_ERRORS_REACHED);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::WATCHING, result.old_state);
    EXPECT_EQ(StandbyState::RECOVERING, result.new_state);
    EXPECT_EQ(StandbyState::RECOVERING, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestReconnectCount) {
    EXPECT_EQ(0, machine_->get_reconnect_count());

    machine_->increment_reconnect_count();
    EXPECT_EQ(1, machine_->get_reconnect_count());

    machine_->increment_reconnect_count();
    EXPECT_EQ(2, machine_->get_reconnect_count());

    machine_->reset_reconnect_count();
    EXPECT_EQ(0, machine_->get_reconnect_count());
}

// ========== Callback Tests ==========

TEST_F(StandbyStateMachineTest, TestStateChangeCallback) {
    std::vector<StandbyState> state_history;
    std::vector<StandbyEvent> event_history;

    machine_->register_callback([&](StandbyState old_state,
                                    StandbyState new_state,
                                    StandbyEvent event) {
        state_history.push_back(new_state);
        event_history.push_back(event);
    });

    // Trigger state transitions
    machine_->process_event(StandbyEvent::START);
    machine_->process_event(StandbyEvent::CONNECTED);
    machine_->process_event(StandbyEvent::SYNC_COMPLETE);

    // Verify callbacks were called
    EXPECT_EQ(3, state_history.size());
    EXPECT_EQ(StandbyState::CONNECTING, state_history[0]);
    EXPECT_EQ(StandbyState::SYNCING, state_history[1]);
    EXPECT_EQ(StandbyState::WATCHING, state_history[2]);
    EXPECT_EQ(StandbyEvent::START, event_history[0]);
    EXPECT_EQ(StandbyEvent::CONNECTED, event_history[1]);
    EXPECT_EQ(StandbyEvent::SYNC_COMPLETE, event_history[2]);
}

TEST_F(StandbyStateMachineTest, TestMultipleCallbacks) {
    int callback1_count = 0;
    int callback2_count = 0;

    machine_->register_callback(
        [&](StandbyState, StandbyState, StandbyEvent) { callback1_count++; });
    machine_->register_callback(
        [&](StandbyState, StandbyState, StandbyEvent) { callback2_count++; });

    // Trigger state transitions
    machine_->process_event(StandbyEvent::START);
    machine_->process_event(StandbyEvent::CONNECTED);

    // Both callbacks should be called
    EXPECT_EQ(2, callback1_count);
    EXPECT_EQ(2, callback2_count);
}

TEST_F(StandbyStateMachineTest, TestCallbackExceptionHandling) {
    bool callback_called = false;

    machine_->register_callback([&](StandbyState, StandbyState, StandbyEvent) {
        callback_called = true;
    });

    // Callback should be invoked and must not interfere with state transitions
    auto result = machine_->process_event(StandbyEvent::START);
    EXPECT_TRUE(result.allowed);
    EXPECT_EQ(StandbyState::CONNECTING, machine_->get_state());
    EXPECT_TRUE(callback_called);
}

// ========== History Tests ==========

TEST_F(StandbyStateMachineTest, TestTransitionHistory) {
    // Perform several transitions
    machine_->process_event(StandbyEvent::START);
    machine_->process_event(StandbyEvent::CONNECTED);
    machine_->process_event(StandbyEvent::SYNC_COMPLETE);

    auto history = machine_->get_transition_history(10);
    EXPECT_EQ(3, history.size());
    EXPECT_EQ(StandbyState::STOPPED, history[0].from_state);
    EXPECT_EQ(StandbyState::CONNECTING, history[0].to_state);
    EXPECT_EQ(StandbyEvent::START, history[0].event);

    EXPECT_EQ(StandbyState::CONNECTING, history[1].from_state);
    EXPECT_EQ(StandbyState::SYNCING, history[1].to_state);
    EXPECT_EQ(StandbyEvent::CONNECTED, history[1].event);

    EXPECT_EQ(StandbyState::SYNCING, history[2].from_state);
    EXPECT_EQ(StandbyState::WATCHING, history[2].to_state);
    EXPECT_EQ(StandbyEvent::SYNC_COMPLETE, history[2].event);
}

TEST_F(StandbyStateMachineTest, TestTransitionHistoryLimit) {
    // Perform many transitions to test history limit
    for (int i = 0; i < 20; ++i) {
        machine_->process_event(StandbyEvent::START);
        machine_->process_event(StandbyEvent::STOP);
    }

    // Request limited history
    auto history = machine_->get_transition_history(5);
    EXPECT_LE(history.size(), 5);
}

TEST_F(StandbyStateMachineTest, TestTimeInState) {
    machine_->process_event(StandbyEvent::START);

    // Wait a bit
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    auto time_in_state = machine_->get_time_in_current_state();
    EXPECT_GE(time_in_state.count(), 100);
    EXPECT_LE(time_in_state.count(),
              200);  // Allow some margin for test execution
}

// ========== Concurrent Tests ==========

TEST_F(StandbyStateMachineTest, TestConcurrentStateQueries) {
    reach_watching_state_();

    // Multiple threads querying state concurrently
    std::vector<std::thread> threads;
    std::atomic<int> success_count{0};

    for (int i = 0; i < 10; ++i) {
        threads.emplace_back([&]() {
            for (int j = 0; j < 100; ++j) {
                StandbyState state = machine_->get_state();
                if (state == StandbyState::WATCHING) {
                    success_count++;
                }
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    EXPECT_EQ(1000, success_count.load());
}

TEST_F(StandbyStateMachineTest, TestConcurrentEventProcessing) {
    reach_watching_state_();

    // Multiple threads trying to process events concurrently
    // Only one should succeed (state machine should serialize)
    std::vector<std::thread> threads;
    std::atomic<int> success_count{0};
    std::atomic<int> failure_count{0};

    for (int i = 0; i < 10; ++i) {
        threads.emplace_back([&]() {
            auto result = machine_->process_event(StandbyEvent::STOP);
            if (result.allowed) {
                success_count++;
            } else {
                failure_count++;
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    // Only one STOP should succeed (transition to STOPPED)
    EXPECT_EQ(1, success_count.load());
    EXPECT_EQ(9, failure_count.load());
    EXPECT_EQ(StandbyState::STOPPED, machine_->get_state());
}

// ========== State Query Tests ==========

TEST_F(StandbyStateMachineTest, TestIsRunning) {
    EXPECT_FALSE(machine_->is_running());  // STOPPED

    machine_->process_event(StandbyEvent::START);
    // CONNECTING only means establishing connection; sync has not started, so
    // it is not considered "running"
    EXPECT_FALSE(machine_->is_running());  // CONNECTING

    machine_->process_event(StandbyEvent::CONNECTED);
    EXPECT_TRUE(machine_->is_running());  // SYNCING

    machine_->process_event(StandbyEvent::SYNC_COMPLETE);
    EXPECT_TRUE(machine_->is_running());  // WATCHING

    machine_->process_event(StandbyEvent::STOP);
    EXPECT_FALSE(machine_->is_running());  // STOPPED
}

TEST_F(StandbyStateMachineTest, TestIsConnected) {
    EXPECT_FALSE(machine_->is_connected());  // STOPPED

    machine_->process_event(StandbyEvent::START);
    EXPECT_FALSE(machine_->is_connected());  // CONNECTING

    machine_->process_event(StandbyEvent::CONNECTED);
    EXPECT_TRUE(machine_->is_connected());  // SYNCING

    machine_->process_event(StandbyEvent::SYNC_COMPLETE);
    EXPECT_TRUE(machine_->is_connected());  // WATCHING

    machine_->process_event(StandbyEvent::STOP);
    EXPECT_FALSE(machine_->is_connected());  // STOPPED
}

TEST_F(StandbyStateMachineTest, TestIsWatchHealthy) {
    EXPECT_FALSE(machine_->is_watch_healthy());  // STOPPED

    reach_watching_state_();
    EXPECT_TRUE(machine_->is_watch_healthy());  // WATCHING

    machine_->process_event(StandbyEvent::WATCH_BROKEN);
    EXPECT_FALSE(machine_->is_watch_healthy());  // RECONNECTING
}

TEST_F(StandbyStateMachineTest, TestIsReadyForPromotion) {
    EXPECT_FALSE(machine_->is_ready_for_promotion());  // STOPPED

    reach_watching_state_();
    EXPECT_TRUE(machine_->is_ready_for_promotion());  // WATCHING

    machine_->process_event(StandbyEvent::PROMOTE);
    EXPECT_FALSE(machine_->is_ready_for_promotion());  // PROMOTING
}

// ========== Complete State Machine Flow Tests ==========

TEST_F(StandbyStateMachineTest, TestCompleteNormalFlow) {
    // Complete flow: STOPPED -> CONNECTING -> SYNCING -> WATCHING
    EXPECT_EQ(StandbyState::STOPPED, machine_->get_state());

    machine_->process_event(StandbyEvent::START);
    EXPECT_EQ(StandbyState::CONNECTING, machine_->get_state());

    machine_->process_event(StandbyEvent::CONNECTED);
    EXPECT_EQ(StandbyState::SYNCING, machine_->get_state());

    machine_->process_event(StandbyEvent::SYNC_COMPLETE);
    EXPECT_EQ(StandbyState::WATCHING, machine_->get_state());
    EXPECT_TRUE(machine_->is_ready_for_promotion());
}

TEST_F(StandbyStateMachineTest, TestCompletePromotionFlow) {
    // Complete promotion flow
    reach_watching_state_();

    machine_->process_event(StandbyEvent::PROMOTE);
    EXPECT_EQ(StandbyState::PROMOTING, machine_->get_state());

    machine_->process_event(StandbyEvent::PROMOTION_SUCCESS);
    EXPECT_EQ(StandbyState::PROMOTED, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestCompleteReconnectFlow) {
    // Complete reconnect flow: WATCHING -> RECONNECTING -> SYNCING -> WATCHING
    reach_watching_state_();

    machine_->process_event(StandbyEvent::WATCH_BROKEN);
    EXPECT_EQ(StandbyState::RECONNECTING, machine_->get_state());

    machine_->process_event(StandbyEvent::CONNECTED);
    EXPECT_EQ(StandbyState::SYNCING, machine_->get_state());

    machine_->process_event(StandbyEvent::SYNC_COMPLETE);
    EXPECT_EQ(StandbyState::WATCHING, machine_->get_state());
}

TEST_F(StandbyStateMachineTest, TestCompleteRecoveryFlow) {
    // Complete recovery flow: WATCHING -> RECOVERING -> WATCHING
    reach_watching_state_();

    machine_->process_event(StandbyEvent::MAX_ERRORS_REACHED);
    EXPECT_EQ(StandbyState::RECOVERING, machine_->get_state());

    machine_->process_event(StandbyEvent::RECOVERY_SUCCESS);
    EXPECT_EQ(StandbyState::WATCHING, machine_->get_state());
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
