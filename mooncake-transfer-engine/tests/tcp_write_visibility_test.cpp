// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Contract tests for TcpTransport completion semantics (issue #2086).
//
// Under the legacy (v1) framing, a WRITE was reported COMPLETED when the
// final chunk reached the initiator's kernel socket buffer: destination
// memory could still be mutating megabytes later (measured 166/400
// iterations torn, worst case the entire 2.4 MB descriptor undelivered),
// and a server-side rejection was invisible to the initiator (a
// single-chunk WRITE to an unregistered address "succeeded"). The v2
// acknowledged framing makes COMPLETED mean "applied at the destination"
// and failures mean failures; these tests pin that contract and the
// mixed-version behavior. The main visibility test fails against the
// legacy framing (which the MC_TCP_PROTO=1 escape hatch still selects).

#include <arpa/inet.h>
#include <endian.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <json/json.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common.h"
#include "config.h"
#include "transfer_engine.h"
#include "transport/transport.h"

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
namespace mooncake {
void tcpTransportSetLaneConnectHandlerHookForTest(
    void (*hook)() noexcept) noexcept;
void tcpTransportSetLaneConnectFailureInjectionHookForTest(
    bool (*hook)(size_t) noexcept) noexcept;
void tcpTransportSetLaneObserverHookForTest(
    void (*hook)(int, size_t, uint64_t, size_t, bool) noexcept) noexcept;
void tcpTransportSetLaneRetryHandlerHookForTest(
    void (*hook)() noexcept) noexcept;
void tcpTransportSetLaneAdmissionHandlerHookForTest(
    void (*hook)() noexcept) noexcept;
void tcpTransportSetLaneFailureReasonHookForTest(
    void (*hook)(int) noexcept) noexcept;
void tcpTransportSetSessionProgressHookForTest(
    int (*hook)(int, bool) noexcept) noexcept;
void tcpTransportSetStartTransferMetadataHookForTest(
    void (*hook)() noexcept) noexcept;
bool tcpTransportLaneTypesAreMoveOnlyForTest() noexcept;
}  // namespace mooncake
#endif

using namespace mooncake;

namespace {

constexpr size_t kBigLength = 2432 * 1024;  // ~2.4 MB, as reported in #2086
constexpr size_t kSmallLength = 16 * 1024;  // 16 KB control size
constexpr size_t kRegionAlign = 4 * 1024 * 1024;
constexpr int kIterations = 400;
constexpr int kNoiseThreads = 3;

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
enum LaneTestEvent {
    kLaneQueueAdmitted = 1,
    kLaneQueueRejected = 2,
    kLaneConnecting = 3,
    kLaneBusy = 4,
    kLaneTerminal = 5,
    kLaneShutdownClean = 6,
    kLaneLateHandler = 7,
    kLaneRetryArmed = 8,
    kLaneRetryFired = 9,
    kLaneRetryLate = 10,
    kLaneCooldownStarted = 11,
    kLaneAdmissionPending = 12,
    kLaneAdmissionPromoted = 13,
    kLaneAdmissionTimerArmed = 14,
    kLaneAdmissionTimerFired = 15,
    kLaneAdmissionTimerLate = 16,
    kLaneAdmissionHardRejected = 17,
};

enum WorkFailureReasonForTest {
    kWorkQueueFull = 0,
    kWorkQueueTimeout = 1,
    kWorkRuntimeUnavailable = 2,
    kWorkConnectFailed = 3,
    kWorkSessionFailed = 4,
    kWorkShutdown = 5,
};

enum SessionProgressTestEvent {
    kSessionReadBodySuccess = 1,
    kSessionWriteAckSuccess = 2,
    kSessionTimeoutCommitted = 3,
    kSessionTimeoutStale = 4,
    kSessionTerminal = 5,
};

enum SessionProgressTestAction {
    kSessionProgressNoAction = 0,
    kSessionCommitTimeoutBeforeProgress = 1,
    kSessionReplayPreviousTimeoutAfterProgress = 2,
};

std::atomic<bool> lane_connect_handler_entered{false};
std::atomic<int> lane_connect_injection_call_count{0};
std::atomic<bool> release_lane_connect_handler{false};
std::atomic<bool> hold_lane_connect_handler{false};
std::atomic<bool> hold_lane_connect_after_busy{false};
std::atomic<bool> connecting_lane_had_current{false};
std::atomic<bool> retry_handler_entered{false};
std::atomic<bool> release_retry_handler{false};
std::atomic<bool> hold_retry_handler{false};
std::atomic<bool> retry_armed_observer_entered{false};
std::atomic<bool> release_retry_armed_observer{false};
std::atomic<bool> hold_retry_armed_observer{false};
std::atomic<bool> admission_handler_entered{false};
std::atomic<bool> release_admission_handler{false};
std::atomic<bool> hold_admission_handler{false};
std::atomic<size_t> maximum_observed_queue_depth{0};
std::atomic<size_t> maximum_observed_pending_depth{0};
std::atomic<size_t> maximum_observed_socket_count{0};
std::atomic<int> queue_rejection_count{0};
std::atomic<int> lane_connecting_count{0};
std::atomic<int> lane_busy_count{0};
std::atomic<int> lane_terminal_count{0};
std::atomic<size_t> lane_terminal_socket_count{0};
std::atomic<int> lane_shutdown_clean_count{0};
std::atomic<int> late_lane_handler_count{0};
std::atomic<int> retry_armed_count{0};
std::atomic<int> retry_fired_count{0};
std::atomic<int> retry_late_count{0};
std::atomic<int> cooldown_started_count{0};
std::atomic<int> admission_pending_count{0};
std::atomic<int> admission_promoted_count{0};
std::atomic<int> admission_timer_armed_count{0};
std::atomic<int> admission_timer_fired_count{0};
std::atomic<int> admission_timer_late_count{0};
std::atomic<int> admission_hard_rejection_count{0};
std::atomic<int> queue_full_failure_count{0};
std::atomic<int> queue_timeout_failure_count{0};
std::atomic<int> connect_failure_count{0};
std::atomic<int> runtime_unavailable_failure_count{0};
std::atomic<int> session_failure_count{0};
std::atomic<int> shutdown_failure_count{0};
std::atomic<int> session_progress_target_event{0};
std::atomic<int> session_progress_action{0};
std::atomic<int> session_timeout_committed_count{0};
std::atomic<int> session_timeout_stale_count{0};
std::atomic<int> session_terminal_count{0};
std::atomic<int> session_dirty_terminal_count{0};
std::atomic<bool> session_timeout_commit_entered{false};
std::atomic<bool> session_timeout_commit_had_write_in_flight{false};
std::atomic<bool> hold_session_timeout_commit{false};
std::atomic<bool> release_session_timeout_commit{false};
std::atomic<bool> start_transfer_metadata_hook_entered{false};
std::atomic<bool> release_start_transfer_metadata_hook{false};

template <typename Predicate, typename Rep, typename Period>
bool waitForPredicate(Predicate&& predicate,
                      std::chrono::duration<Rep, Period> timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return predicate();
}

template <typename T>
void updateMaximum(std::atomic<T>& value, T candidate) noexcept {
    T previous = value.load(std::memory_order_relaxed);
    while (previous < candidate &&
           !value.compare_exchange_weak(previous, candidate,
                                        std::memory_order_relaxed)) {
    }
}

void resetLaneTestState() noexcept {
    lane_connect_handler_entered.store(false, std::memory_order_release);
    lane_connect_injection_call_count.store(0, std::memory_order_release);
    release_lane_connect_handler.store(false, std::memory_order_release);
    hold_lane_connect_handler.store(false, std::memory_order_release);
    hold_lane_connect_after_busy.store(false, std::memory_order_release);
    connecting_lane_had_current.store(false, std::memory_order_release);
    retry_handler_entered.store(false, std::memory_order_release);
    release_retry_handler.store(false, std::memory_order_release);
    hold_retry_handler.store(false, std::memory_order_release);
    retry_armed_observer_entered.store(false, std::memory_order_release);
    release_retry_armed_observer.store(false, std::memory_order_release);
    hold_retry_armed_observer.store(false, std::memory_order_release);
    admission_handler_entered.store(false, std::memory_order_release);
    release_admission_handler.store(false, std::memory_order_release);
    hold_admission_handler.store(false, std::memory_order_release);
    maximum_observed_queue_depth.store(0, std::memory_order_release);
    maximum_observed_pending_depth.store(0, std::memory_order_release);
    maximum_observed_socket_count.store(0, std::memory_order_release);
    queue_rejection_count.store(0, std::memory_order_release);
    lane_connecting_count.store(0, std::memory_order_release);
    lane_busy_count.store(0, std::memory_order_release);
    lane_terminal_count.store(0, std::memory_order_release);
    lane_terminal_socket_count.store(0, std::memory_order_release);
    lane_shutdown_clean_count.store(0, std::memory_order_release);
    late_lane_handler_count.store(0, std::memory_order_release);
    retry_armed_count.store(0, std::memory_order_release);
    retry_fired_count.store(0, std::memory_order_release);
    retry_late_count.store(0, std::memory_order_release);
    cooldown_started_count.store(0, std::memory_order_release);
    admission_pending_count.store(0, std::memory_order_release);
    admission_promoted_count.store(0, std::memory_order_release);
    admission_timer_armed_count.store(0, std::memory_order_release);
    admission_timer_fired_count.store(0, std::memory_order_release);
    admission_timer_late_count.store(0, std::memory_order_release);
    admission_hard_rejection_count.store(0, std::memory_order_release);
    queue_full_failure_count.store(0, std::memory_order_release);
    queue_timeout_failure_count.store(0, std::memory_order_release);
    connect_failure_count.store(0, std::memory_order_release);
    runtime_unavailable_failure_count.store(0, std::memory_order_release);
    session_failure_count.store(0, std::memory_order_release);
    shutdown_failure_count.store(0, std::memory_order_release);
}

void resetSessionProgressTestState() noexcept {
    session_progress_target_event.store(0, std::memory_order_release);
    session_progress_action.store(0, std::memory_order_release);
    session_timeout_committed_count.store(0, std::memory_order_release);
    session_timeout_stale_count.store(0, std::memory_order_release);
    session_terminal_count.store(0, std::memory_order_release);
    session_dirty_terminal_count.store(0, std::memory_order_release);
    session_timeout_commit_entered.store(false, std::memory_order_release);
    session_timeout_commit_had_write_in_flight.store(false,
                                                     std::memory_order_release);
    hold_session_timeout_commit.store(false, std::memory_order_release);
    release_session_timeout_commit.store(false, std::memory_order_release);
}

bool failSecondLaneConnectAttemptOnce(size_t) noexcept {
    const int attempt = lane_connect_injection_call_count.fetch_add(1) + 1;
    return attempt == 2;
}

bool failLaneOneAndTwoConnectAttempt(size_t lane_id) noexcept {
    lane_connect_injection_call_count.fetch_add(1, std::memory_order_relaxed);
    return lane_id == 1 || lane_id == 2;
}

void releaseLaneConnectHandler() noexcept {
    release_lane_connect_handler.store(true, std::memory_order_release);
}

void blockLaneConnectHandler() noexcept {
    if (!hold_lane_connect_handler.load(std::memory_order_acquire)) return;
    lane_connect_handler_entered.store(true, std::memory_order_release);
    while (!release_lane_connect_handler.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

void releaseRetryHandler() noexcept {
    release_retry_handler.store(true, std::memory_order_release);
}

void blockRetryHandler() noexcept {
    if (!hold_retry_handler.load(std::memory_order_acquire)) return;
    retry_handler_entered.store(true, std::memory_order_release);
    while (!release_retry_handler.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

void releaseRetryArmedObserver() noexcept {
    release_retry_armed_observer.store(true, std::memory_order_release);
}

void releaseAdmissionHandler() noexcept {
    release_admission_handler.store(true, std::memory_order_release);
}

void blockAdmissionHandler() noexcept {
    if (!hold_admission_handler.load(std::memory_order_acquire)) return;
    admission_handler_entered.store(true, std::memory_order_release);
    while (!release_admission_handler.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

void observeLaneState(int event, size_t queue_depth, uint64_t,
                      size_t active_sockets, bool lane_has_current) noexcept {
    if (event < kLaneAdmissionPending || event > kLaneAdmissionHardRejected)
        updateMaximum(maximum_observed_queue_depth, queue_depth);
    updateMaximum(maximum_observed_socket_count, active_sockets);
    if (event == kLaneConnecting && lane_has_current)
        connecting_lane_had_current.store(true, std::memory_order_release);
    if (event == kLaneConnecting)
        lane_connecting_count.fetch_add(1, std::memory_order_relaxed);
    if (event == kLaneBusy) {
        lane_busy_count.fetch_add(1, std::memory_order_relaxed);
        if (hold_lane_connect_after_busy.load(std::memory_order_acquire))
            hold_lane_connect_handler.store(true, std::memory_order_release);
    }
    if (event == kLaneQueueRejected)
        queue_rejection_count.fetch_add(1, std::memory_order_relaxed);
    if (event == kLaneTerminal) {
        lane_terminal_count.fetch_add(1, std::memory_order_relaxed);
        lane_terminal_socket_count.store(active_sockets,
                                         std::memory_order_release);
    }
    if (event == kLaneShutdownClean)
        lane_shutdown_clean_count.fetch_add(1, std::memory_order_relaxed);
    if (event == kLaneLateHandler)
        late_lane_handler_count.fetch_add(1, std::memory_order_relaxed);
    if (event == kLaneRetryArmed) {
        retry_armed_count.fetch_add(1, std::memory_order_relaxed);
        if (hold_retry_armed_observer.load(std::memory_order_acquire)) {
            retry_armed_observer_entered.store(true, std::memory_order_release);
            while (
                !release_retry_armed_observer.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
    }
    if (event == kLaneRetryFired)
        retry_fired_count.fetch_add(1, std::memory_order_relaxed);
    if (event == kLaneRetryLate)
        retry_late_count.fetch_add(1, std::memory_order_relaxed);
    if (event == kLaneCooldownStarted)
        cooldown_started_count.fetch_add(1, std::memory_order_relaxed);
    if (event == kLaneAdmissionPending) {
        admission_pending_count.fetch_add(1, std::memory_order_relaxed);
        updateMaximum(maximum_observed_pending_depth, queue_depth);
    }
    if (event == kLaneAdmissionPromoted) {
        admission_promoted_count.fetch_add(1, std::memory_order_relaxed);
        updateMaximum(maximum_observed_pending_depth, queue_depth);
    }
    if (event == kLaneAdmissionTimerArmed)
        admission_timer_armed_count.fetch_add(1, std::memory_order_relaxed);
    if (event == kLaneAdmissionTimerFired)
        admission_timer_fired_count.fetch_add(1, std::memory_order_relaxed);
    if (event == kLaneAdmissionTimerLate)
        admission_timer_late_count.fetch_add(1, std::memory_order_relaxed);
    if (event == kLaneAdmissionHardRejected)
        admission_hard_rejection_count.fetch_add(1, std::memory_order_relaxed);
}

void observeWorkFailureReason(int reason) noexcept {
    if (reason == kWorkQueueFull)
        queue_full_failure_count.fetch_add(1, std::memory_order_relaxed);
    if (reason == kWorkQueueTimeout)
        queue_timeout_failure_count.fetch_add(1, std::memory_order_relaxed);
    if (reason == kWorkConnectFailed)
        connect_failure_count.fetch_add(1, std::memory_order_relaxed);
    if (reason == kWorkRuntimeUnavailable)
        runtime_unavailable_failure_count.fetch_add(1,
                                                    std::memory_order_relaxed);
    if (reason == kWorkSessionFailed)
        session_failure_count.fetch_add(1, std::memory_order_relaxed);
    if (reason == kWorkShutdown)
        shutdown_failure_count.fetch_add(1, std::memory_order_relaxed);
}

int observeSessionProgress(int event, bool detail) noexcept {
    if (event == kSessionTimeoutCommitted) {
        session_timeout_committed_count.fetch_add(1, std::memory_order_relaxed);
        session_timeout_commit_had_write_in_flight.store(
            detail, std::memory_order_release);
        if (hold_session_timeout_commit.load(std::memory_order_acquire)) {
            session_timeout_commit_entered.store(true,
                                                 std::memory_order_release);
            while (!release_session_timeout_commit.load(
                std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
    }
    if (event == kSessionTimeoutStale)
        session_timeout_stale_count.fetch_add(1, std::memory_order_relaxed);
    if (event == kSessionTerminal) {
        session_terminal_count.fetch_add(1, std::memory_order_relaxed);
        if (!detail)
            session_dirty_terminal_count.fetch_add(1,
                                                   std::memory_order_relaxed);
    }
    if (event !=
        session_progress_target_event.load(std::memory_order_acquire)) {
        return kSessionProgressNoAction;
    }
    return session_progress_action.exchange(kSessionProgressNoAction,
                                            std::memory_order_acq_rel);
}

void blockStartTransferAfterMetadataLookup() noexcept {
    start_transfer_metadata_hook_entered.store(true, std::memory_order_release);
    while (
        !release_start_transfer_metadata_hook.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

class ScopedStartTransferMetadataHook {
   public:
    ScopedStartTransferMetadataHook() {
        start_transfer_metadata_hook_entered.store(false,
                                                   std::memory_order_release);
        release_start_transfer_metadata_hook.store(false,
                                                   std::memory_order_release);
        tcpTransportSetStartTransferMetadataHookForTest(
            blockStartTransferAfterMetadataLookup);
    }

    ~ScopedStartTransferMetadataHook() { reset(); }

    void release() noexcept {
        release_start_transfer_metadata_hook.store(true,
                                                   std::memory_order_release);
    }

    void reset() noexcept {
        if (!active_) return;
        release();
        tcpTransportSetStartTransferMetadataHookForTest(nullptr);
        active_ = false;
    }

   private:
    bool active_ = true;
};

class ScopedLaneHooks {
   public:
    explicit ScopedLaneHooks(bool block_first_connect_handler = false,
                             bool block_after_busy = false,
                             bool block_retry = false,
                             bool block_retry_armed = false,
                             bool block_admission = false,
                             bool fail_second_connect = false) {
        resetLaneTestState();
        tcpTransportSetLaneObserverHookForTest(observeLaneState);
        tcpTransportSetLaneFailureReasonHookForTest(observeWorkFailureReason);
        if (fail_second_connect) {
            tcpTransportSetLaneConnectFailureInjectionHookForTest(
                failSecondLaneConnectAttemptOnce);
        }
        if (block_first_connect_handler || block_after_busy) {
            hold_lane_connect_handler.store(block_first_connect_handler,
                                            std::memory_order_release);
            hold_lane_connect_after_busy.store(block_after_busy,
                                               std::memory_order_release);
            tcpTransportSetLaneConnectHandlerHookForTest(
                blockLaneConnectHandler);
        }
        if (block_retry) {
            hold_retry_handler.store(true, std::memory_order_release);
            tcpTransportSetLaneRetryHandlerHookForTest(blockRetryHandler);
        }
        hold_retry_armed_observer.store(block_retry_armed,
                                        std::memory_order_release);
        if (block_admission) {
            hold_admission_handler.store(true, std::memory_order_release);
            tcpTransportSetLaneAdmissionHandlerHookForTest(
                blockAdmissionHandler);
        }
    }

    ~ScopedLaneHooks() { reset(); }

    void reset() noexcept {
        if (!active_) return;
        releaseLaneConnectHandler();
        releaseRetryHandler();
        releaseRetryArmedObserver();
        releaseAdmissionHandler();
        tcpTransportSetLaneConnectHandlerHookForTest(nullptr);
        tcpTransportSetLaneConnectFailureInjectionHookForTest(nullptr);
        tcpTransportSetLaneRetryHandlerHookForTest(nullptr);
        tcpTransportSetLaneAdmissionHandlerHookForTest(nullptr);
        tcpTransportSetLaneObserverHookForTest(nullptr);
        tcpTransportSetLaneFailureReasonHookForTest(nullptr);
        active_ = false;
    }

   private:
    bool active_ = true;
};

class ScopedSessionProgressHooks {
   public:
    ScopedSessionProgressHooks(int target_event = 0,
                               int action = kSessionProgressNoAction,
                               bool block_timeout_commit = false) {
        resetSessionProgressTestState();
        session_progress_target_event.store(target_event,
                                            std::memory_order_release);
        session_progress_action.store(action, std::memory_order_release);
        hold_session_timeout_commit.store(block_timeout_commit,
                                          std::memory_order_release);
        tcpTransportSetSessionProgressHookForTest(observeSessionProgress);
    }

    ~ScopedSessionProgressHooks() { reset(); }

    void releaseTimeoutCommit() noexcept {
        release_session_timeout_commit.store(true, std::memory_order_release);
    }

    void reset() noexcept {
        if (!active_) return;
        releaseTimeoutCommit();
        tcpTransportSetSessionProgressHookForTest(nullptr);
        active_ = false;
    }

   private:
    bool active_ = true;
};
#endif

void reclaimBatchDescAfterEngineShutdownForTest(Transport::BatchID batch_id) {
#ifndef CONFIG_USE_BATCH_DESC_SET
    // These shutdown tests deliberately destroy TransferEngine with work still
    // outstanding, so normal freeBatchID cannot be called. The caller must
    // wait for engine destruction to return (and thus for its worker to join)
    // before reclaiming a descriptor that no callback can touch anymore.
    delete &Transport::toBatchDesc(batch_id);
#else
    // The batch descriptor registry owns (and may already reclaim) this object.
    (void)batch_id;
#endif
}

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* old = std::getenv(name)) {
            had_old_value_ = true;
            old_value_ = old;
        }
        setenv(name_.c_str(), value, 1);
    }

    ~ScopedEnvVar() {
        if (had_old_value_)
            setenv(name_.c_str(), old_value_.c_str(), 1);
        else
            unsetenv(name_.c_str());
    }

    ScopedEnvVar(const ScopedEnvVar&) = delete;
    ScopedEnvVar& operator=(const ScopedEnvVar&) = delete;

   private:
    std::string name_;
    std::string old_value_;
    bool had_old_value_ = false;
};

struct TestSessionHeader {
    uint64_t size;
    uint64_t addr;
    uint8_t opcode;
};

static_assert(sizeof(TestSessionHeader) == 24,
              "legacy TCP header ABI changed unexpectedly");

// Small in-process implementation of the HTTP metadata key/value contract.
// It lets refresh tests update the authoritative store first and then exercise
// TransferEngine::syncSegmentCache(), rather than mutating the cached
// SegmentDesc returned by getSegmentDescByID().
class LocalHttpMetadataServer {
   public:
    // on_put runs on the server thread before a PUT is stored and answered.
    explicit LocalHttpMetadataServer(std::function<void()> on_put = {})
        : on_put_(std::move(on_put)) {
        listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd_ < 0) return;
        int one = 1;
        if (setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one,
                       sizeof(one)) != 0)
            return;

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = 0;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr),
                 sizeof(addr)) != 0)
            return;
        if (listen(listen_fd_, 16) != 0) return;

        socklen_t len = sizeof(addr);
        if (getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len) !=
            0)
            return;
        port_ = ntohs(addr.sin_port);
        ok_ = true;
        thread_ = std::thread([this] { serve(); });
    }

    ~LocalHttpMetadataServer() {
        stopped_.store(true, std::memory_order_release);
        if (listen_fd_ >= 0) (void)shutdown(listen_fd_, SHUT_RDWR);
        if (thread_.joinable()) thread_.join();
        if (listen_fd_ >= 0) close(listen_fd_);
    }

    bool ok() const { return ok_; }
    std::string uri() const {
        return "http://127.0.0.1:" + std::to_string(port_) + "/metadata";
    }

    bool rewriteStoredRpcHost(const std::string& server_name,
                              const std::string& new_host) {
        std::lock_guard<std::mutex> lock(values_mutex_);
        size_t rewritten = 0;
        for (auto& [key, encoded] : values_) {
            if (key != "mooncake/rpc_meta/" + server_name) continue;
            Json::CharReaderBuilder reader_builder;
            Json::Value value;
            std::string errors;
            std::unique_ptr<Json::CharReader> reader(
                reader_builder.newCharReader());
            if (!reader->parse(encoded.data(), encoded.data() + encoded.size(),
                               &value, &errors) ||
                !value.isMember("ip_or_host_name")) {
                continue;
            }
            value["ip_or_host_name"] = new_host;
            const int64_t now_ns = getCurrentTimeInNano();
            uint64_t metadata_version =
                now_ns > 0 ? static_cast<uint64_t>(now_ns / 1000) : 1;
            if (value.isMember("metadata_version") &&
                value["metadata_version"].isUInt64() &&
                value["metadata_version"].asUInt64() >= metadata_version) {
                metadata_version = value["metadata_version"].asUInt64() + 1;
            }
            value["metadata_version"] =
                static_cast<Json::UInt64>(metadata_version);
            Json::StreamWriterBuilder writer_builder;
            writer_builder["indentation"] = "";
            encoded = Json::writeString(writer_builder, value);
            ++rewritten;
        }
        return rewritten == 1;
    }

    bool rewriteStoredTcpProtoVersion(const std::string& segment_name,
                                      int new_version,
                                      bool zero_metadata_version) {
        std::lock_guard<std::mutex> lock(values_mutex_);
        const std::string target_key = "mooncake/ram/" + segment_name;
        auto it = values_.find(target_key);
        if (it == values_.end()) return false;
        Json::CharReaderBuilder reader_builder;
        Json::Value value;
        std::string errors;
        std::unique_ptr<Json::CharReader> reader(
            reader_builder.newCharReader());
        if (!reader->parse(it->second.data(),
                           it->second.data() + it->second.size(), &value,
                           &errors)) {
            return false;
        }
        value["tcp_proto_version"] = new_version;
        if (zero_metadata_version) {
            value.removeMember("metadata_version");
        }
        Json::StreamWriterBuilder writer_builder;
        writer_builder["indentation"] = "";
        it->second = Json::writeString(writer_builder, value);
        return true;
    }

   private:
    static std::string decodeUrlComponent(const std::string& value) {
        auto hexDigit = [](char c) -> int {
            if (c >= '0' && c <= '9') return c - '0';
            if (c >= 'a' && c <= 'f') return c - 'a' + 10;
            if (c >= 'A' && c <= 'F') return c - 'A' + 10;
            return -1;
        };
        std::string decoded;
        decoded.reserve(value.size());
        for (size_t i = 0; i < value.size(); ++i) {
            if (value[i] == '%' && i + 2 < value.size()) {
                const int high = hexDigit(value[i + 1]);
                const int low = hexDigit(value[i + 2]);
                if (high >= 0 && low >= 0) {
                    decoded.push_back(static_cast<char>((high << 4) | low));
                    i += 2;
                    continue;
                }
            }
            decoded.push_back(value[i] == '+' ? ' ' : value[i]);
        }
        return decoded;
    }

    static bool sendExact(int fd, const std::string& value) {
        size_t offset = 0;
        while (offset < value.size()) {
            const ssize_t n = send(fd, value.data() + offset,
                                   value.size() - offset, MSG_NOSIGNAL);
            if (n <= 0) return false;
            offset += static_cast<size_t>(n);
        }
        return true;
    }

    static bool readRequest(int fd, std::string& request) {
        constexpr size_t kMaximumRequestSize = 1 << 20;
        char buffer[4096];
        size_t header_end = std::string::npos;
        while ((header_end = request.find("\r\n\r\n")) == std::string::npos) {
            const ssize_t n = recv(fd, buffer, sizeof(buffer), 0);
            if (n <= 0) return false;
            request.append(buffer, static_cast<size_t>(n));
            if (request.size() > kMaximumRequestSize) return false;
        }

        size_t content_length = 0;
        std::istringstream headers(request.substr(0, header_end));
        std::string line;
        std::getline(headers, line);
        while (std::getline(headers, line)) {
            if (!line.empty() && line.back() == '\r') line.pop_back();
            std::string lower = line;
            std::transform(lower.begin(), lower.end(), lower.begin(),
                           [](unsigned char c) { return std::tolower(c); });
            constexpr char kContentLength[] = "content-length:";
            if (lower.rfind(kContentLength, 0) == 0) {
                content_length =
                    std::stoull(line.substr(sizeof(kContentLength) - 1));
            }
        }

        const size_t complete_size = header_end + 4 + content_length;
        while (request.size() < complete_size) {
            const ssize_t n = recv(fd, buffer, sizeof(buffer), 0);
            if (n <= 0) return false;
            request.append(buffer, static_cast<size_t>(n));
            if (request.size() > kMaximumRequestSize) return false;
        }
        return true;
    }

    void handle(int fd) {
        std::string request;
        if (!readRequest(fd, request)) return;

        const size_t request_line_end = request.find("\r\n");
        if (request_line_end == std::string::npos) return;
        std::istringstream request_line(request.substr(0, request_line_end));
        std::string method;
        std::string target;
        std::string version;
        request_line >> method >> target >> version;
        (void)version;
        const size_t key_pos = target.find("?key=");
        if (key_pos == std::string::npos) return;
        const std::string key = decodeUrlComponent(target.substr(key_pos + 5));

        std::string body = "{}";
        int status = 200;
        if (method == "PUT") {
            if (on_put_) on_put_();
            const size_t header_end = request.find("\r\n\r\n");
            const std::string value = request.substr(header_end + 4);
            std::lock_guard<std::mutex> lock(values_mutex_);
            values_[key] = value;
        } else if (method == "GET") {
            std::lock_guard<std::mutex> lock(values_mutex_);
            auto it = values_.find(key);
            if (it == values_.end()) {
                status = 404;
            } else {
                body = it->second;
            }
        } else if (method == "DELETE") {
            std::lock_guard<std::mutex> lock(values_mutex_);
            values_.erase(key);
        } else {
            status = 405;
        }

        const std::string response =
            "HTTP/1.1 " + std::to_string(status) +
            (status == 200 ? " OK\r\n" : " Error\r\n") +
            "Content-Type: application/json\r\nContent-Length: " +
            std::to_string(body.size()) + "\r\nConnection: close\r\n\r\n" +
            body;
        (void)sendExact(fd, response);
    }

    void serve() {
        while (!stopped_.load(std::memory_order_acquire)) {
            const int fd = accept(listen_fd_, nullptr, nullptr);
            if (fd < 0) break;
            handle(fd);
            close(fd);
        }
    }

    int listen_fd_ = -1;
    uint16_t port_ = 0;
    bool ok_ = false;
    std::thread thread_;
    std::atomic<bool> stopped_{false};
    std::mutex values_mutex_;
    std::unordered_map<std::string, std::string> values_;
    std::function<void()> on_put_;
};

// Minimal legacy-server behavior for a flagged WRITE: v1 does not recognize
// opcode 0x81 as WRITE, so it treats the request as READ and streams payload
// bytes without consuming the initiator's body. A sequential v2 client then
// deadlocks once both socket directions fill; the concurrent status read must
// reject the non-status bytes and cancel the body promptly.
class LegacyReadServer {
   public:
    // keep_open=true models the real v1 server loop: after streaming the
    // "READ payload" it does NOT close, it waits for the next 24-byte
    // header. For flagged requests shorter than a status frame this is the
    // configuration that used to hang a v2 initiator forever (fewer than 8
    // payload bytes ever arrive, no EOF, no deadline).
    explicit LegacyReadServer(bool keep_open = false) : keep_open_(keep_open) {
        listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd_ < 0) return;
        int one = 1;
        if (setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one,
                       sizeof(one)) != 0)
            return;

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = 0;
        // The production HTTP-metadata path advertises the engine-selected
        // LAN address in RPC metadata even when local_server_name is a
        // loopback test name. Listen on every local interface so the stale
        // descriptor can redirect either that path or P2PHANDSHAKE's
        // loopback path to this fake legacy peer.
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        if (bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr),
                 sizeof(addr)) != 0)
            return;
        if (listen(listen_fd_, 1) != 0) return;

        socklen_t len = sizeof(addr);
        if (getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len) !=
            0)
            return;
        port_ = ntohs(addr.sin_port);
        ok_ = true;
        thread_ = std::thread([this] { serve(); });
    }

    ~LegacyReadServer() { join(); }

    uint16_t port() const { return port_; }
    bool ok() const { return ok_; }

    void join() {
        // Wake a blocked accept if the client failed before connecting. This
        // keeps a failed assertion from turning into a hung test process.
        if (listen_fd_ >= 0) (void)shutdown(listen_fd_, SHUT_RDWR);
        if (thread_.joinable()) thread_.join();
        if (listen_fd_ >= 0) {
            close(listen_fd_);
            listen_fd_ = -1;
        }
    }

    bool sawFlaggedWrite() const { return saw_flagged_write_.load(); }

   private:
    static bool recvExact(int fd, void* buffer, size_t size) {
        char* out = static_cast<char*>(buffer);
        while (size) {
            ssize_t n = recv(fd, out, size, 0);
            if (n <= 0) return false;
            out += n;
            size -= static_cast<size_t>(n);
        }
        return true;
    }

    void serve() {
        int fd = accept(listen_fd_, nullptr, nullptr);
        if (fd < 0) return;

        timeval timeout{8, 0};
        (void)setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout,
                         sizeof(timeout));
        (void)setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout,
                         sizeof(timeout));

        TestSessionHeader header{};
        if (!recvExact(fd, &header, sizeof(header))) {
            close(fd);
            return;
        }
        saw_flagged_write_.store(header.opcode == 0x81);

        const uint64_t total = le64toh(header.size);
        std::vector<char> payload(64 * 1024, static_cast<char>(0xA5));
        uint64_t sent = 0;
        while (sent < total) {
            size_t chunk = std::min<uint64_t>(payload.size(), total - sent);
            ssize_t n = send(fd, payload.data(), chunk, MSG_NOSIGNAL);
            if (n <= 0) break;
            sent += static_cast<uint64_t>(n);
        }
        if (keep_open_) {
            // v1 loop: wait for the next header; leaves only when the
            // client drops the connection (or the test tears down the
            // listener, which shuts the accepted fd's peer down too).
            TestSessionHeader next{};
            (void)recvExact(fd, &next, sizeof(next));
        }
        close(fd);
    }

    int listen_fd_ = -1;
    uint16_t port_ = 0;
    bool ok_ = false;
    bool keep_open_ = false;
    std::thread thread_;
    std::atomic<bool> saw_flagged_write_{false};
};

// Accepts TCP connections but deliberately never reads request headers or
// bodies. Large writes therefore remain in progress until closePeer() drops
// the accepted sockets.
class HoldingWriteServer {
   public:
    HoldingWriteServer() {
        listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd_ < 0) return;
        int one = 1;
        if (setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one,
                       sizeof(one)) != 0)
            return;

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = 0;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        if (bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr),
                 sizeof(addr)) != 0)
            return;
        if (listen(listen_fd_, 64) != 0) return;

        socklen_t len = sizeof(addr);
        if (getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len) !=
            0)
            return;
        port_ = ntohs(addr.sin_port);
        ok_ = true;
        thread_ = std::thread([this] { acceptLoop(); });
    }

    ~HoldingWriteServer() {
        closePeer();
        if (listen_fd_ >= 0) close(listen_fd_);
    }

    bool ok() const { return ok_; }
    uint16_t port() const { return port_; }
    int acceptedCount() const { return accepted_count_.load(); }
    int maxAcceptedCount() const { return max_accepted_count_.load(); }

    bool waitForAccepted(int count, std::chrono::seconds timeout) const {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (acceptedCount() < count &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return acceptedCount() >= count;
    }

    int activeAcceptedCount() const {
        std::lock_guard<std::mutex> lock(accepted_mutex_);
        return static_cast<int>(accepted_fds_.size());
    }

    bool closeOneAccepted() {
        int fd = -1;
        {
            std::lock_guard<std::mutex> lock(accepted_mutex_);
            if (accepted_fds_.empty()) return false;
            fd = accepted_fds_.front();
            accepted_fds_.erase(accepted_fds_.begin());
        }
        (void)shutdown(fd, SHUT_RDWR);
        close(fd);
        return true;
    }

    void closePeer() {
        if (closed_.exchange(true)) return;
        if (listen_fd_ >= 0) (void)shutdown(listen_fd_, SHUT_RDWR);
        if (thread_.joinable()) thread_.join();

        std::vector<int> accepted;
        {
            std::lock_guard<std::mutex> lock(accepted_mutex_);
            accepted.swap(accepted_fds_);
        }
        for (int fd : accepted) {
            (void)shutdown(fd, SHUT_RDWR);
            close(fd);
        }
    }

   private:
    void acceptLoop() {
        while (!closed_.load()) {
            int fd = accept(listen_fd_, nullptr, nullptr);
            if (fd < 0) break;
            if (closed_.load()) {
                close(fd);
                break;
            }

            {
                std::lock_guard<std::mutex> lock(accepted_mutex_);
                accepted_fds_.push_back(fd);
            }
            const int count = accepted_count_.fetch_add(1) + 1;
            int previous_max = max_accepted_count_.load();
            while (previous_max < count &&
                   !max_accepted_count_.compare_exchange_weak(previous_max,
                                                              count)) {
            }
        }
    }

    int listen_fd_ = -1;
    uint16_t port_ = 0;
    bool ok_ = false;
    std::thread thread_;
    mutable std::mutex accepted_mutex_;
    std::vector<int> accepted_fds_;
    std::atomic<bool> closed_{false};
    std::atomic<int> accepted_count_{0};
    std::atomic<int> max_accepted_count_{0};
};

// Reads a complete request header and optionally a fixed prefix of the WRITE
// payload, then stops consuming. The receive window is kept deliberately
// small so a large request cannot finish in the initiator's kernel buffers.
// Condition variables expose protocol events; wall-clock time is used only by
// the test's bounded no-progress watchdog.
class PayloadStallingWriteServer {
   public:
    explicit PayloadStallingWriteServer(size_t payload_prefix_to_read)
        : payload_prefix_to_read_(payload_prefix_to_read) {
        listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd_ < 0) return;
        int one = 1;
        if (setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one,
                       sizeof(one)) != 0)
            return;

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = 0;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        if (bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr),
                 sizeof(addr)) != 0)
            return;
        if (listen(listen_fd_, 1) != 0) return;

        socklen_t len = sizeof(addr);
        if (getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len) !=
            0)
            return;
        port_ = ntohs(addr.sin_port);
        ok_ = true;
        thread_ = std::thread([this] { serve(); });
    }

    ~PayloadStallingWriteServer() { release(); }

    bool ok() const { return ok_; }
    uint16_t port() const { return port_; }

    bool waitForHeader(std::chrono::seconds timeout) {
        std::unique_lock<std::mutex> lock(event_mutex_);
        return event_cv_.wait_for(lock, timeout,
                                  [this] { return header_received_; });
    }

    bool waitForPayloadPrefix(std::chrono::seconds timeout) {
        std::unique_lock<std::mutex> lock(event_mutex_);
        return event_cv_.wait_for(lock, timeout,
                                  [this] { return payload_prefix_received_; });
    }

    void release() {
        {
            std::lock_guard<std::mutex> lock(event_mutex_);
            released_ = true;
        }
        event_cv_.notify_all();
        if (listen_fd_ >= 0) (void)shutdown(listen_fd_, SHUT_RDWR);
        int accepted = -1;
        {
            std::lock_guard<std::mutex> lock(socket_mutex_);
            accepted = accepted_fd_;
        }
        if (accepted >= 0) (void)shutdown(accepted, SHUT_RDWR);
        if (thread_.joinable()) thread_.join();
        if (accepted >= 0) close(accepted);
        {
            std::lock_guard<std::mutex> lock(socket_mutex_);
            accepted_fd_ = -1;
        }
        if (listen_fd_ >= 0) {
            close(listen_fd_);
            listen_fd_ = -1;
        }
    }

   private:
    static bool recvExact(int fd, void* buffer, size_t size) {
        char* out = static_cast<char*>(buffer);
        while (size) {
            const ssize_t n = recv(fd, out, size, 0);
            if (n <= 0) return false;
            out += n;
            size -= static_cast<size_t>(n);
        }
        return true;
    }

    void serve() {
        const int fd = accept(listen_fd_, nullptr, nullptr);
        if (fd < 0) return;
        {
            std::lock_guard<std::mutex> lock(socket_mutex_);
            accepted_fd_ = fd;
        }
        int receive_buffer = 4096;
        if (payload_prefix_to_read_ == 0) {
            (void)setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &receive_buffer,
                             sizeof(receive_buffer));
        }

        TestSessionHeader header{};
        if (!recvExact(fd, &header, sizeof(header))) return;
        {
            std::lock_guard<std::mutex> lock(event_mutex_);
            header_received_ = true;
        }
        event_cv_.notify_all();

        const size_t prefix =
            std::min<uint64_t>(payload_prefix_to_read_, le64toh(header.size));
        std::vector<char> payload(prefix);
        if (prefix != 0 && !recvExact(fd, payload.data(), prefix)) return;
        if (prefix != 0) {
            (void)setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &receive_buffer,
                             sizeof(receive_buffer));
        }
        {
            std::lock_guard<std::mutex> lock(event_mutex_);
            payload_prefix_received_ = true;
        }
        event_cv_.notify_all();

        std::unique_lock<std::mutex> lock(event_mutex_);
        event_cv_.wait(lock, [this] { return released_; });
    }

    const size_t payload_prefix_to_read_;
    int listen_fd_ = -1;
    uint16_t port_ = 0;
    bool ok_ = false;
    std::thread thread_;
    std::mutex socket_mutex_;
    int accepted_fd_ = -1;
    std::mutex event_mutex_;
    std::condition_variable event_cv_;
    bool header_received_ = false;
    bool payload_prefix_received_ = false;
    bool released_ = false;
};

// Keeps a local TCP port bound but deliberately never listens. Linux rejects
// connect attempts deterministically, without blackhole-address timing.
class UnavailableTcpPeer {
   public:
    UnavailableTcpPeer() {
        fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ < 0) return;

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = 0;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        if (bind(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0)
            return;

        socklen_t len = sizeof(addr);
        if (getsockname(fd_, reinterpret_cast<sockaddr*>(&addr), &len) != 0)
            return;
        port_ = ntohs(addr.sin_port);
        ok_ = true;
    }

    ~UnavailableTcpPeer() {
        if (fd_ >= 0) close(fd_);
    }

    bool ok() const { return ok_; }
    uint16_t port() const { return port_; }

   private:
    int fd_ = -1;
    uint16_t port_ = 0;
    bool ok_ = false;
};

// Minimal v2 WRITE server that keeps accepted connections open and processes
// multiple request/ack exchanges on each one.
class ReusingWriteServer {
   public:
    explicit ReusingWriteServer(bool hold_first_ack = false,
                                const char* bind_address = nullptr)
        : hold_first_ack_(hold_first_ack) {
        listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd_ < 0) return;
        int one = 1;
        if (setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one,
                       sizeof(one)) != 0)
            return;

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = 0;
        if (bind_address) {
            if (inet_pton(AF_INET, bind_address, &addr.sin_addr) != 1) return;
        } else {
            addr.sin_addr.s_addr = htonl(INADDR_ANY);
        }
        if (bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr),
                 sizeof(addr)) != 0)
            return;
        if (listen(listen_fd_, 16) != 0) return;

        socklen_t len = sizeof(addr);
        if (getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len) !=
            0)
            return;
        port_ = ntohs(addr.sin_port);
        ok_ = true;
        accept_thread_ = std::thread([this] { acceptLoop(); });
    }

    ~ReusingWriteServer() { stop(); }

    bool ok() const { return ok_; }
    uint16_t port() const { return port_; }
    int acceptedCount() const { return accepted_count_.load(); }
    void closeClientConnections() {
        std::lock_guard<std::mutex> lock(connection_mutex_);
        for (int fd : accepted_fds_) (void)shutdown(fd, SHUT_RDWR);
    }
    int activeAcceptedCount() const {
        std::lock_guard<std::mutex> lock(connection_mutex_);
        return static_cast<int>(accepted_fds_.size());
    }
    bool waitForNoActiveConnections(std::chrono::milliseconds timeout) const {
        std::unique_lock<std::mutex> lock(connection_mutex_);
        return connection_cv_.wait_for(
            lock, timeout, [this] { return accepted_fds_.empty(); });
    }

    bool waitForRequests(int count, std::chrono::seconds timeout) const {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (request_count_.load() < count &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return request_count_.load() >= count;
    }

    bool waitForFirstRequest(std::chrono::seconds timeout) const {
        return waitForPredicate(
            [this] {
                return first_request_received_.load(std::memory_order_acquire);
            },
            timeout);
    }

    void releaseFirstAck() noexcept {
        release_first_ack_.store(true, std::memory_order_release);
    }

    bool waitForFirstAckSent(std::chrono::seconds timeout) const {
        return waitForPredicate(
            [this] { return first_ack_sent_.load(std::memory_order_acquire); },
            timeout);
    }

    std::vector<uint64_t> requestAddresses() const {
        std::lock_guard<std::mutex> lock(request_mutex_);
        return request_addresses_;
    }

   private:
    static bool recvExact(int fd, void* buffer, size_t size) {
        char* out = static_cast<char*>(buffer);
        while (size) {
            ssize_t n = recv(fd, out, size, 0);
            if (n <= 0) return false;
            out += n;
            size -= static_cast<size_t>(n);
        }
        return true;
    }

    static bool sendExact(int fd, const void* buffer, size_t size) {
        const char* in = static_cast<const char*>(buffer);
        while (size) {
            ssize_t n = send(fd, in, size, MSG_NOSIGNAL);
            if (n <= 0) return false;
            in += n;
            size -= static_cast<size_t>(n);
        }
        return true;
    }

    void acceptLoop() {
        while (!stopped_.load()) {
            int fd = accept(listen_fd_, nullptr, nullptr);
            if (fd < 0) break;
            if (stopped_.load()) {
                close(fd);
                break;
            }
            {
                std::lock_guard<std::mutex> lock(connection_mutex_);
                accepted_fds_.push_back(fd);
                connection_threads_.emplace_back(
                    [this, fd] { serveConnection(fd); });
            }
            accepted_count_.fetch_add(1);
        }
    }

    void serveConnection(int fd) {
        std::vector<char> payload(64 * 1024);
        bool keep_serving = true;
        while (!stopped_.load()) {
            TestSessionHeader header{};
            if (!recvExact(fd, &header, sizeof(header))) break;
            {
                std::lock_guard<std::mutex> lock(request_mutex_);
                request_addresses_.push_back(le64toh(header.addr));
            }
            uint64_t remaining = le64toh(header.size);
            while (remaining) {
                const size_t chunk =
                    std::min<uint64_t>(payload.size(), remaining);
                if (!recvExact(fd, payload.data(), chunk)) {
                    keep_serving = false;
                    break;
                }
                remaining -= chunk;
            }
            if (!keep_serving) break;

            const int request_index =
                requests_received_.fetch_add(1, std::memory_order_acq_rel);
            if (hold_first_ack_ && request_index == 0) {
                first_request_received_.store(true, std::memory_order_release);
                while (!release_first_ack_.load(std::memory_order_acquire) &&
                       !stopped_.load(std::memory_order_acquire)) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            }

            constexpr uint64_t kStatusOk = 0x4D435456ull << 32;
            const uint64_t status = htole64(kStatusOk);
            if (!sendExact(fd, &status, sizeof(status))) break;
            if (hold_first_ack_ && request_index == 0)
                first_ack_sent_.store(true, std::memory_order_release);
            request_count_.fetch_add(1);
        }
        {
            std::lock_guard<std::mutex> lock(connection_mutex_);
            auto it = std::find(accepted_fds_.begin(), accepted_fds_.end(), fd);
            if (it != accepted_fds_.end()) accepted_fds_.erase(it);
            close(fd);
        }
        connection_cv_.notify_all();
    }

    void stop() {
        if (stopped_.exchange(true)) return;
        releaseFirstAck();
        if (listen_fd_ >= 0) (void)shutdown(listen_fd_, SHUT_RDWR);
        if (accept_thread_.joinable()) accept_thread_.join();

        {
            std::lock_guard<std::mutex> lock(connection_mutex_);
            for (int fd : accepted_fds_) (void)shutdown(fd, SHUT_RDWR);
        }
        for (auto& thread : connection_threads_)
            if (thread.joinable()) thread.join();
        if (listen_fd_ >= 0) close(listen_fd_);
    }

    int listen_fd_ = -1;
    uint16_t port_ = 0;
    bool ok_ = false;
    std::thread accept_thread_;
    mutable std::mutex connection_mutex_;
    mutable std::condition_variable connection_cv_;
    mutable std::mutex request_mutex_;
    std::vector<int> accepted_fds_;
    std::vector<std::thread> connection_threads_;
    std::vector<uint64_t> request_addresses_;
    std::atomic<bool> stopped_{false};
    std::atomic<int> accepted_count_{0};
    std::atomic<int> request_count_{0};
    const bool hold_first_ack_;
    std::atomic<int> requests_received_{0};
    std::atomic<bool> first_request_received_{false};
    std::atomic<bool> release_first_ack_{false};
    std::atomic<bool> first_ack_sent_{false};
};

struct EngineHandle {
    std::unique_ptr<TransferEngine> engine;
    void* pool = nullptr;

    ~EngineHandle() {
        engine.reset();  // unregisters memory before the pool goes away
        free(pool);
    }
    Transport::SegmentID segment_id = 0;
    uint64_t remote_base = 0;
    bool ok = false;  // ASSERT_* in a helper only aborts the helper

    void init(const std::string& metadata_server,
              const std::string& server_name, size_t pool_size,
              const std::string& remote_segment_name = {},
              bool configure_pool_env = true) {
        // Exercise the pooled-connection path by default (default on in
        // production): connection reuse vs. discard-on-unclean-exchange is
        // part of the contract under test. Avoid mutating environ if the
        // caller already pinned it (e.g. via ScopedEnvVar before starting any
        // engine threads).
        if (configure_pool_env) {
            const char* cur = std::getenv("MC_TCP_ENABLE_CONNECTION_POOL");
            if (!cur || std::strcmp(cur, "1") != 0) {
                setenv("MC_TCP_ENABLE_CONNECTION_POOL", "1", 1);
            }
        }
        engine = std::make_unique<TransferEngine>(false);
        auto hp = parseHostNameWithPort(server_name);
        int rc = engine->init(metadata_server, server_name, hp.first.c_str(),
                              hp.second);
        ASSERT_EQ(rc, 0);
        ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
        pool = malloc(pool_size);
        ASSERT_NE(pool, nullptr);
        memset(pool, 0, pool_size);
        rc = engine->registerLocalMemory(pool, pool_size, "cpu:0");
        ASSERT_EQ(rc, 0);
        // The descriptor is fetchable under the name it was registered
        // with: in P2P-handshake mode the RPC port is auto-assigned, so
        // that is the engine-reported ip:port; against a real metadata
        // service (CI runs one at http://...) it is the requested
        // server_name, matching how production callers open segments.
        std::string segment_name = remote_segment_name;
        if (segment_name.empty()) {
            segment_name = (metadata_server == P2PHANDSHAKE)
                               ? engine->getLocalIpAndPort()
                               : server_name;
        }
        segment_id = engine->openSegment(segment_name);
        auto desc = engine->getMetadata()->getSegmentDescByID(segment_id);
        ASSERT_NE(desc, nullptr);
        remote_base = (uint64_t)desc->buffers[0].addr;
        ok = true;
    }
};

void pointTcpSegmentAt(EngineHandle& handle, uint16_t port) {
    auto desc =
        handle.engine->getMetadata()->getSegmentDescByID(handle.segment_id);
    ASSERT_NE(desc, nullptr);
    desc->tcp_data_port = port;
    desc->tcp_proto_version = 2;
}

std::string publishAndRefreshTcpEndpoint(EngineHandle& handle,
                                         Transport::SegmentID segment_id,
                                         uint16_t port,
                                         const std::string& host = {}) {
    auto metadata = handle.engine->getMetadata();
    auto current = metadata->getSegmentDescByID(segment_id);
    EXPECT_NE(current, nullptr);
    if (!current) return {};
    auto authoritative = *current;
    if (!host.empty()) authoritative.tcp_data_host = host;
    authoritative.tcp_data_port = port;
    authoritative.tcp_proto_version = 2;
    EXPECT_EQ(metadata->updateSegmentDesc(current->name, authoritative), 0);
    EXPECT_EQ(handle.engine->syncSegmentCache(current->name), 0);
    auto refreshed = metadata->getSegmentDescByID(segment_id);
    EXPECT_NE(refreshed, nullptr);
    if (refreshed) {
        if (!host.empty()) {
            EXPECT_EQ(refreshed->tcp_data_host, host);
        }
        EXPECT_EQ(refreshed->tcp_data_port, port);
    }
    return current->name;
}

std::string publishAndRefreshTcpEndpoint(EngineHandle& handle, uint16_t port) {
    return publishAndRefreshTcpEndpoint(handle, handle.segment_id, port);
}

TransferRequest makeWriteRequest(const EngineHandle& handle, size_t length,
                                 uint64_t target_offset = 0) {
    TransferRequest request;
    request.opcode = TransferRequest::WRITE;
    request.length = length;
    request.source = handle.pool;
    request.target_id = handle.segment_id;
    request.target_offset =
        target_offset == 0 ? handle.remote_base : target_offset;
    return request;
}

TransferRequest makeReadRequest(const EngineHandle& handle, void* destination,
                                size_t length, uint64_t target_offset = 0) {
    TransferRequest request;
    request.opcode = TransferRequest::READ;
    request.length = length;
    request.source = destination;
    request.target_id = handle.segment_id;
    request.target_offset =
        target_offset == 0 ? handle.remote_base : target_offset;
    return request;
}

// Submit one request and poll until terminal state; returns final status.
TransferStatusEnum runOne(TransferEngine* engine, TransferRequest entry) {
    auto batch_id = engine->allocateBatchID(1);
    Status s = engine->submitTransfer(batch_id, {entry});
    if (!s.ok()) return TransferStatusEnum::FAILED;
    TransferStatus status;
    status.s = TransferStatusEnum::WAITING;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (status.s != TransferStatusEnum::COMPLETED &&
           status.s != TransferStatusEnum::FAILED) {
        if (std::chrono::steady_clock::now() >= deadline)
            return TransferStatusEnum::TIMEOUT;
        s = engine->getTransferStatus(batch_id, 0, status);
        if (!s.ok()) return TransferStatusEnum::FAILED;
        std::this_thread::yield();
    }
    (void)engine->freeBatchID(batch_id);
    return status.s;
}

bool waitForBatchTerminal(TransferEngine* engine, Transport::BatchID batch_id,
                          size_t task_count, std::chrono::seconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        bool all_terminal = true;
        for (size_t task_id = 0; task_id < task_count; ++task_id) {
            TransferStatus status;
            status.s = TransferStatusEnum::WAITING;
            if (!engine->getTransferStatus(batch_id, task_id, status).ok() ||
                (status.s != TransferStatusEnum::COMPLETED &&
                 status.s != TransferStatusEnum::FAILED)) {
                all_terminal = false;
            }
        }
        if (all_terminal) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    for (size_t task_id = 0; task_id < task_count; ++task_id) {
        TransferStatus status;
        status.s = TransferStatusEnum::WAITING;
        if (!engine->getTransferStatus(batch_id, task_id, status).ok() ||
            (status.s != TransferStatusEnum::COMPLETED &&
             status.s != TransferStatusEnum::FAILED)) {
            return false;
        }
    }
    return true;
}

template <typename Rep, typename Period>
bool waitForTaskTerminal(TransferEngine* engine, Transport::BatchID batch_id,
                         std::chrono::duration<Rep, Period> timeout,
                         TransferStatusEnum* final_status = nullptr) {
    TransferStatus status;
    status.s = TransferStatusEnum::WAITING;
    const bool terminal = waitForPredicate(
        [&] {
            status.s = TransferStatusEnum::WAITING;
            if (!engine->getTransferStatus(batch_id, 0, status).ok())
                return false;
            return status.s == TransferStatusEnum::COMPLETED ||
                   status.s == TransferStatusEnum::FAILED;
        },
        timeout);
    if (final_status) *final_status = status.s;
    return terminal;
}

void expectEverySliceCompletedExactlyOnce(Transport::BatchID batch_id) {
    const auto& batch = Transport::toBatchDesc(batch_id);
    for (size_t task_id = 0; task_id < batch.task_list.size(); ++task_id) {
        const auto& task = batch.task_list[task_id];
        const uint64_t success =
            __atomic_load_n(&task.success_slice_count, __ATOMIC_RELAXED);
        const uint64_t failed =
            __atomic_load_n(&task.failed_slice_count, __ATOMIC_RELAXED);
        const uint64_t slices =
            __atomic_load_n(&task.slice_count, __ATOMIC_RELAXED);
        EXPECT_EQ(success + failed, slices) << "task " << task_id;
        for (const auto* slice : task.slice_list) {
            EXPECT_TRUE(slice->status == Transport::Slice::SUCCESS ||
                        slice->status == Transport::Slice::FAILED)
                << "task " << task_id;
        }
    }
}

void expectEverySliceCompletedExactlyOnceAfterShutdown(
    Transport::BatchID batch_id) {
    expectEverySliceCompletedExactlyOnce(batch_id);
}

void expectEverySliceSucceededExactlyOnceAfterShutdown(
    Transport::BatchID batch_id) {
    const auto& batch = Transport::toBatchDesc(batch_id);
    for (size_t task_id = 0; task_id < batch.task_list.size(); ++task_id) {
        const auto& task = batch.task_list[task_id];
        const uint64_t success =
            __atomic_load_n(&task.success_slice_count, __ATOMIC_RELAXED);
        const uint64_t failed =
            __atomic_load_n(&task.failed_slice_count, __ATOMIC_RELAXED);
        const uint64_t slices =
            __atomic_load_n(&task.slice_count, __ATOMIC_RELAXED);
        EXPECT_EQ(success, slices) << "task " << task_id;
        EXPECT_EQ(failed, 0u) << "task " << task_id;
        for (const auto* slice : task.slice_list)
            EXPECT_EQ(slice->status, Transport::Slice::SUCCESS)
                << "task " << task_id;
    }
}

}  // namespace

TEST(TcpWriteVisibilityTest, CompletedWriteIsVisibleToSubsequentRead) {
    const char* env = std::getenv("MC_METADATA_SERVER");
    std::string metadata_server = env ? env : "P2PHANDSHAKE";
    const char* name_env = std::getenv("MC_LOCAL_SERVER_NAME");
    std::string server_name = name_env ? name_env : "127.0.0.2:17901";

    const size_t pool_size = 64ull << 20;
    EngineHandle h;
    h.init(metadata_server, server_name, pool_size);
    ASSERT_TRUE(h.ok) << "engine/segment setup failed";

    // Region layout inside the registered pool (all offsets from pool base):
    //   [0, kBigLength)                       : WRITE target region
    //   [kRegionAlign, +kBigLength)           : local staging for WRITE
    //   [3*kRegionAlign + t*kRegionAlign, ...): per-noise-thread scratch
    char* base = (char*)h.pool;
    char* write_src = base + kRegionAlign;

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> noise_failures{0};
    std::vector<std::thread> noise;
    for (int t = 0; t < kNoiseThreads; ++t) {
        noise.emplace_back([&, t] {
            char* src = base + (3 + 2 * t) * kRegionAlign;
            uint64_t dst_off = (4 + 2 * t) * kRegionAlign;
            memset(src, 0x5A + t, kSmallLength);
            while (!stop.load(std::memory_order_relaxed)) {
                TransferRequest entry;
                entry.opcode = TransferRequest::WRITE;
                entry.length = kSmallLength;
                entry.source = src;
                entry.target_id = h.segment_id;
                entry.target_offset = h.remote_base + dst_off;
                if (runOne(h.engine.get(), entry) !=
                    TransferStatusEnum::COMPLETED)
                    noise_failures++;
            }
        });
    }

    uint64_t torn_reads = 0;
    uint64_t torn_bytes_worst = 0;
    int first_bad_iter = -1;
    for (int iter = 1; iter <= kIterations; ++iter) {
        // Generation-stamped pattern: every byte identifies the iteration.
        memset(write_src, iter & 0xFF, kBigLength);

        TransferRequest w;
        w.opcode = TransferRequest::WRITE;
        w.length = kBigLength;
        w.source = write_src;
        w.target_id = h.segment_id;
        w.target_offset = h.remote_base;  // region at pool offset 0
        ASSERT_EQ(runOne(h.engine.get(), w), TransferStatusEnum::COMPLETED)
            << "WRITE failed at iteration " << iter;

        // The WRITE is COMPLETED. The API contract (matching RDMA WRITE
        // semantics, which disaggregated-serving integrations rely on when
        // they notify the consumer out-of-band) is that destination memory
        // is now fully written. Verify by direct local inspection of the
        // destination region — this is exactly what a decode instance does
        // after the prefill side signals transfer completion. Scan backwards:
        // the tail chunks are the ones still in flight when the initiator's
        // final local send completes.
        size_t bad = 0;
        for (size_t i = kBigLength; i-- > 0;) {
            if ((unsigned char)base[i] != (unsigned char)(iter & 0xFF)) {
                bad = i + 1;  // bytes [0, i] not yet guaranteed; count prefix
                break;
            }
        }
        if (bad) {
            torn_reads++;
            torn_bytes_worst = std::max<uint64_t>(torn_bytes_worst, bad);
            if (first_bad_iter < 0) first_bad_iter = iter;
            // Show it is a visibility delay, not data loss: wait for the
            // server-side drain to finish before the next iteration so
            // generations do not overlap.
            while (memcmp(base, write_src, kBigLength) != 0)
                std::this_thread::yield();
        }
    }

    stop = true;
    for (auto& t : noise) t.join();

    EXPECT_EQ(torn_reads, 0u)
        << torn_reads << "/" << kIterations
        << " reads observed destination bytes not matching the COMPLETED "
           "write (worst: "
        << torn_bytes_worst << " stale bytes; first at iteration "
        << first_bad_iter << "; noise failures: " << noise_failures.load()
        << ")";
}

// A server-side rejection must surface as FAILED, not silent success: under
// v1 framing a single-chunk WRITE to an unregistered address reported
// COMPLETED because the protocol had no channel for the server to say no.
TEST(TcpWriteVisibilityTest, RejectedWriteMustFail) {
    const char* env = std::getenv("MC_METADATA_SERVER");
    std::string metadata_server = env ? env : "P2PHANDSHAKE";
    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17902", 8ull << 20);
    ASSERT_TRUE(h.ok) << "engine/segment setup failed";

    char* src = (char*)h.pool;
    memset(src, 0xAB, kSmallLength);
    TransferRequest w;
    w.opcode = TransferRequest::WRITE;
    w.length = kSmallLength;
    w.source = src;
    w.target_id = h.segment_id;
    // One page past the registered pool: the server rejects it in address
    // validation.
    w.target_offset = h.remote_base + (8ull << 20) + 4096;
    EXPECT_EQ(runOne(h.engine.get(), w), TransferStatusEnum::FAILED);

    // The connection that carried the rejected request must not poison
    // subsequent transfers.
    w.target_offset = h.remote_base + kRegionAlign;
    EXPECT_EQ(runOne(h.engine.get(), w), TransferStatusEnum::COMPLETED);
}

// A v2 server rejects an invalid destination immediately after the header,
// while a large client body is still in flight. FAILED is also the caller's
// source-buffer lifetime boundary, so it must not be published until closing
// the socket has quiesced the outstanding async_write.
TEST(TcpWriteVisibilityTest, LargeRejectedWriteQuiescesSourceBeforeFailure) {
    const char* env = std::getenv("MC_METADATA_SERVER");
    std::string metadata_server = env ? env : "P2PHANDSHAKE";
    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17906", 8ull << 20);
    ASSERT_TRUE(h.ok) << "engine/segment setup failed";

    constexpr size_t kLength = 32ull << 20;  // exceed the socket buffers
    void* source = mmap(nullptr, kLength, PROT_READ | PROT_WRITE,
                        MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(source, MAP_FAILED);
    memset(source, 0x6D, kLength);

    TransferRequest w;
    w.opcode = TransferRequest::WRITE;
    w.length = kLength;
    w.source = source;
    w.target_id = h.segment_id;
    w.target_offset = h.remote_base + (8ull << 20) + 4096;

    auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(runOne(h.engine.get(), w), TransferStatusEnum::FAILED);
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::seconds(3));

    ASSERT_EQ(mprotect(source, kLength, PROT_NONE), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    ASSERT_EQ(mprotect(source, kLength, PROT_READ | PROT_WRITE), 0);
    ASSERT_EQ(munmap(source, kLength), 0);

    // The rejected exchange is unclean, so the next request must use a fresh
    // connection rather than inheriting the server's mid-session state.
    char* small_source = static_cast<char*>(h.pool);
    memset(small_source, 0x42, kSmallLength);
    w.length = kSmallLength;
    w.source = small_source;
    w.target_offset = h.remote_base + kRegionAlign;
    EXPECT_EQ(runOne(h.engine.get(), w), TransferStatusEnum::COMPLETED);
}

// v2 READ round-trip: exercises the status-frame-then-data framing in both
// directions, including content integrity and a rejected READ surfacing as
// FAILED (v1 could only signal that by dropping the connection).
TEST(TcpWriteVisibilityTest, V2ReadRoundTripAndRejectedRead) {
    const char* env = std::getenv("MC_METADATA_SERVER");
    std::string metadata_server = env ? env : "P2PHANDSHAKE";
    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17904", 16ull << 20);
    ASSERT_TRUE(h.ok) << "engine/segment setup failed";

    char* base = (char*)h.pool;
    char* src = base + kRegionAlign;
    char* dst = base + 2 * kRegionAlign;
    for (size_t i = 0; i < kBigLength; ++i) src[i] = (char)(i * 131 + 7);

    TransferRequest w;
    w.opcode = TransferRequest::WRITE;
    w.length = kBigLength;
    w.source = src;
    w.target_id = h.segment_id;
    w.target_offset = h.remote_base;
    ASSERT_EQ(runOne(h.engine.get(), w), TransferStatusEnum::COMPLETED);

    TransferRequest r;
    r.opcode = TransferRequest::READ;
    r.length = kBigLength;
    r.source = dst;
    r.target_id = h.segment_id;
    r.target_offset = h.remote_base;
    ASSERT_EQ(runOne(h.engine.get(), r), TransferStatusEnum::COMPLETED);
    // v2 WRITE completion means the destination was already applied, so the
    // read-back must match immediately — no drain wait.
    EXPECT_EQ(memcmp(dst, src, kBigLength), 0);

    // A READ of an unregistered range must fail via the error status frame.
    r.target_offset = h.remote_base + (16ull << 20) + 4096;
    EXPECT_EQ(runOne(h.engine.get(), r), TransferStatusEnum::FAILED);

    // And the pool must still be usable afterwards.
    r.target_offset = h.remote_base;
    EXPECT_EQ(runOne(h.engine.get(), r), TransferStatusEnum::COMPLETED);
}

#ifdef ENABLE_MULTI_PROTOCOL
TEST(TcpWriteVisibilityTest,
     ExplicitProtocolRoutingFailureLeavesBatchReusable) {
    ScopedEnvVar tcp_version("MC_TCP_PROTO", "2");
    ScopedEnvVar connection_pool("MC_TCP_ENABLE_CONNECTION_POOL", "1");
    EngineHandle receiver;
    receiver.init(P2PHANDSHAKE, "127.0.0.1:0", kSmallLength * 2);
    ASSERT_TRUE(receiver.ok);
    EngineHandle sender;
    sender.init(P2PHANDSHAKE, "127.0.0.1:0", kSmallLength * 2,
                receiver.engine->getLocalIpAndPort());
    ASSERT_TRUE(sender.ok);

    auto* source = static_cast<char*>(sender.pool);
    memset(source, 'a', kSmallLength);
    memset(source + kSmallLength, 'b', kSmallLength);
    std::vector requests{
        makeWriteRequest(sender, kSmallLength),
        makeWriteRequest(sender, kSmallLength,
                         sender.remote_base + kSmallLength),
    };
    requests[1].source = source + kSmallLength;
    requests[1].target_id = static_cast<Transport::SegmentID>(-1);

    auto& engine = *sender.engine;
    const auto batch = engine.allocateBatchID(requests.size());
    ASSERT_NE(batch, INVALID_BATCH_ID);
    std::string protocol = "tcp";
    auto rejected = engine.mp_submitTransfer(batch, requests, protocol);
    EXPECT_TRUE(rejected.IsInvalidArgument()) << rejected.ToString();

    requests[1].target_id = sender.segment_id;
    auto retry = engine.mp_submitTransfer(batch, requests, protocol);
    if (!retry.ok()) (void)engine.freeBatchID(batch);
    ASSERT_TRUE(retry.ok()) << retry.ToString();
    ASSERT_TRUE(waitForBatchTerminal(&engine, batch, requests.size(),
                                     std::chrono::seconds(5)));
    for (size_t i = 0; i < requests.size(); ++i) {
        TransferStatus status;
        ASSERT_TRUE(engine.getTransferStatus(batch, i, status).ok());
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(status.transferred_bytes, kSmallLength);
    }
    EXPECT_EQ(memcmp(receiver.pool, sender.pool, kSmallLength * 2), 0);
    auto freed = engine.freeBatchID(batch);
    EXPECT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
}
#endif

TEST(TcpWriteVisibilityTest, GroupedScatterReadWritePreservesEveryFragment) {
    EngineHandle h;
    h.init(P2PHANDSHAKE, "127.0.0.1:17941", 4ull << 20);
    ASSERT_TRUE(h.ok);
    auto descriptor = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    auto* local = static_cast<char*>(h.pool) + (2ull << 20);
    auto* remote = static_cast<char*>(h.pool);
    constexpr size_t count = 256;
    constexpr size_t length = 128;
    std::vector<size_t> local_offsets(count), remote_offsets(count);
    std::vector<size_t> lengths(count, length);
    for (size_t i = 0; i < count; ++i) {
        local_offsets[i] = i * 256;
        remote_offsets[i] = i * 384;
    }
    for (auto opcode : {TransferRequest::READ, TransferRequest::WRITE}) {
        memset(local, 0, 1ull << 20);
        memset(remote, 0, 1ull << 20);
        for (size_t i = 0; i < count; ++i) {
            auto* source = opcode == TransferRequest::READ
                               ? remote + remote_offsets[i]
                               : local + local_offsets[i];
            memset(source, static_cast<int>(i % 251 + 1), length);
        }
        std::vector<size_t> completions(count);
        TransferEngine::ScatterTransferRange range{
            .opcode = opcode,
            .remote_segment = descriptor->name,
            .remote_base_offset = h.remote_base,
            .remote_size = 1ull << 20,
            .local_buffer = local,
            .local_capacity = 1ull << 20,
            .local_offsets = local_offsets,
            .remote_offsets = remote_offsets,
            .lengths = lengths,
            .on_fragment_complete =
                [&](size_t i, const Status& status) {
                    EXPECT_TRUE(status.ok());
                    ++completions[i];
                },
        };
        auto operation = h.engine->submitScatter({range});
        ASSERT_TRUE(operation.wait().ok());
        for (size_t i = 0; i < count; ++i) {
            EXPECT_EQ(completions[i], 1u);
            EXPECT_EQ(memcmp(local + local_offsets[i],
                             remote + remote_offsets[i], length),
                      0);
            EXPECT_EQ(local[local_offsets[i] + length], 0);
            EXPECT_EQ(remote[remote_offsets[i] + length], 0);
        }
    }
}

TEST(TcpWriteVisibilityTest, GroupedScatterPreservesPartialFailureResults) {
    EngineHandle h;
    constexpr size_t pool_size = 4ull << 20;
    h.init(P2PHANDSHAKE, "127.0.0.1:17942", pool_size);
    ASSERT_TRUE(h.ok);
    auto descriptor = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    auto* local = static_cast<char*>(h.pool) + (2ull << 20);
    std::vector<size_t> local_offsets{0, 256, 512};
    // The middle fragment passes the supplied descriptor bounds but is
    // rejected by the peer's actual registration, exercising transport failure.
    std::vector<size_t> remote_offsets{0, pool_size + 4096, 512};
    std::vector<size_t> lengths(3, 128);
    for (auto opcode : {TransferRequest::READ, TransferRequest::WRITE}) {
        memset(h.pool, 37, 1024);
        memset(local, 73, 1024);
        std::vector<size_t> completions(3);
        std::vector<bool> succeeded(3);
        TransferEngine::ScatterTransferRange range{
            .opcode = opcode,
            .remote_segment = descriptor->name,
            .remote_base_offset = h.remote_base,
            .remote_size = pool_size + 8192,
            .local_buffer = local,
            .local_capacity = 1024,
            .local_offsets = local_offsets,
            .remote_offsets = remote_offsets,
            .lengths = lengths,
            .on_fragment_complete =
                [&](size_t i, const Status& status) {
                    ++completions[i];
                    succeeded[i] = status.ok();
                },
        };
        auto operation = h.engine->submitScatter({range});
        EXPECT_FALSE(operation.wait().ok());
        EXPECT_EQ(completions, (std::vector<size_t>{1, 1, 1}));
        EXPECT_EQ(succeeded, (std::vector<bool>{true, false, true}));
        EXPECT_EQ(local[256], 73);
        for (size_t i : {0u, 2u})
            EXPECT_EQ(memcmp(local + local_offsets[i],
                             static_cast<char*>(h.pool) + remote_offsets[i],
                             lengths[i]),
                      0);
    }
}

TEST(TcpWriteVisibilityTest, ReceiverVisibleWriteWaitsForReceiverAck) {
    // Pooled single write + zero-length v2 write + empty entries +
    // event-enabled batch completion via shared MultiTransport lifecycle.
    {
        ScopedEnvVar pooling("MC_TCP_ENABLE_CONNECTION_POOL", "1");
        ReusingWriteServer peer(/*hold_first_ack=*/true);
        ASSERT_TRUE(peer.ok());
        EngineHandle h;
        h.init(P2PHANDSHAKE, "127.0.0.2:17991", kSmallLength, {},
               /*configure_pool_env=*/false);
        ASSERT_TRUE(h.ok);
        pointTcpSegmentAt(h, peer.port());

        // Empty entries succeed without mutating BatchDesc.
        const auto empty_batch = h.engine->allocateBatchID(1);
        EXPECT_TRUE(h.engine->submitReceiverVisibleWrite(empty_batch, {}).ok());
        EXPECT_TRUE(Transport::toBatchDesc(empty_batch).task_list.empty());
        EXPECT_TRUE(h.engine->freeBatchID(empty_batch).ok());

        // Valid v2 zero-length write completes locally without wire I/O.
        auto zero_req = makeWriteRequest(h, 0);
        const auto zero_batch = h.engine->allocateBatchID(1);
        ASSERT_TRUE(
            h.engine->submitReceiverVisibleWrite(zero_batch, {zero_req}).ok());
        TransferStatus zero_status;
        ASSERT_TRUE(waitForTaskTerminal(h.engine.get(), zero_batch,
                                        std::chrono::seconds(5),
                                        &zero_status.s));
        EXPECT_EQ(zero_status.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(peer.acceptedCount(), 0);
        const auto zero_freed = h.engine->freeBatchID(zero_batch);
        EXPECT_TRUE(zero_freed.ok() || zero_freed.IsBatchCleanupDeferred());

        const auto batch = h.engine->allocateBatchID(1);
        ASSERT_TRUE(h.engine
                        ->submitReceiverVisibleWrite(
                            batch, {makeWriteRequest(h, kSmallLength)})
                        .ok());
        EXPECT_TRUE(peer.waitForFirstRequest(std::chrono::seconds(5)));
        TransferStatus status;
        ASSERT_TRUE(h.engine->getTransferStatus(batch, 0, status).ok());
        EXPECT_EQ(status.s, TransferStatusEnum::WAITING);
        peer.releaseFirstAck();
        EXPECT_TRUE(waitForTaskTerminal(h.engine.get(), batch,
                                        std::chrono::seconds(5), &status.s));
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
        const auto freed = h.engine->freeBatchID(batch);
        EXPECT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());

        // Event-enabled batch exercises the shared pre-mutation checks in
        // MultiTransport::submitTransferImpl: empty rejects with
        // InvalidArgument, and classic TCP (supportsBatchCompletionCounter ==
        // false) fails closed with CompletionNotificationUnsupported.
        // Pin slice_timeout = -1 so MC_SLICE_TIMEOUT in the environment cannot
        // prevent enableBatchCompletionNotification from enabling the batch.
        const int64_t saved_slice_timeout = globalConfig().slice_timeout;
        globalConfig().slice_timeout = -1;
        struct RestoreSliceTimeout {
            int64_t saved;
            ~RestoreSliceTimeout() { globalConfig().slice_timeout = saved; }
        } restore_slice_timeout{saved_slice_timeout};
        const auto event_batch = h.engine->allocateBatchID(1);
        ASSERT_TRUE(
            h.engine->enableBatchCompletionNotification(event_batch).ok());
        EXPECT_TRUE(h.engine->submitReceiverVisibleWrite(event_batch, {})
                        .IsInvalidArgument());
        EXPECT_TRUE(h.engine
                        ->submitReceiverVisibleWrite(
                            event_batch, {makeWriteRequest(h, kSmallLength)})
                        .IsCompletionNotificationUnsupported());
        EXPECT_TRUE(Transport::toBatchDesc(event_batch).task_list.empty());
        EXPECT_TRUE(h.engine->freeBatchID(event_batch).ok());
    }
    // Grouped write sequence: task 1 stays WAITING behind task 0 ACK and
    // reuses a single TCP connection.
    {
        ScopedEnvVar pooling("MC_TCP_ENABLE_CONNECTION_POOL", "1");
        ReusingWriteServer peer(/*hold_first_ack=*/true);
        ASSERT_TRUE(peer.ok());
        EngineHandle h;
        h.init(P2PHANDSHAKE, "127.0.0.2:17992", 4 * kSmallLength, {},
               /*configure_pool_env=*/false);
        ASSERT_TRUE(h.ok);
        pointTcpSegmentAt(h, peer.port());
        auto* src0 = static_cast<char*>(h.pool) + 2 * kSmallLength;
        auto* src1 = static_cast<char*>(h.pool) + 3 * kSmallLength;
        memset(src0, 0x21, kSmallLength);
        memset(src1, 0x42, kSmallLength);
        auto req0 = makeWriteRequest(h, kSmallLength, h.remote_base);
        req0.source = src0;
        req0.task_group_id = 7;
        auto req1 =
            makeWriteRequest(h, kSmallLength, h.remote_base + kSmallLength);
        req1.source = src1;
        req1.task_group_id = 7;
        const auto batch = h.engine->allocateBatchID(2);
        ASSERT_TRUE(
            h.engine->submitReceiverVisibleWrite(batch, {req0, req1}).ok());
        EXPECT_TRUE(peer.waitForFirstRequest(std::chrono::seconds(5)));
        TransferStatus status0, status1;
        ASSERT_TRUE(h.engine->getTransferStatus(batch, 0, status0).ok());
        ASSERT_TRUE(h.engine->getTransferStatus(batch, 1, status1).ok());
        EXPECT_EQ(status0.s, TransferStatusEnum::WAITING);
        EXPECT_EQ(status1.s, TransferStatusEnum::WAITING);
        peer.releaseFirstAck();
        ASSERT_TRUE(waitForBatchTerminal(h.engine.get(), batch, 2,
                                         std::chrono::seconds(5)));
        ASSERT_TRUE(h.engine->getTransferStatus(batch, 0, status0).ok());
        ASSERT_TRUE(h.engine->getTransferStatus(batch, 1, status1).ok());
        EXPECT_EQ(status0.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(status1.s, TransferStatusEnum::COMPLETED);
        EXPECT_TRUE(peer.waitForRequests(2, std::chrono::seconds(5)));
        EXPECT_EQ(peer.acceptedCount(), 1);
        const auto freed = h.engine->freeBatchID(batch);
        EXPECT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
    }
}

TEST(TcpWriteVisibilityTest,
     ReceiverVisibleWriteRejectsUnsupportedAndInvalidRequests) {
    EXPECT_EQ(Status::CodeToString(Status::Code::kProtocolUnsupported),
              "ProtocolUnsupported");
    // MC_TCP_PROTO=1 rejects non-zero and zero-length writes with
    // ProtocolUnsupported (distinct from NotImplemented), while empty entries
    // and plain submitTransfer still succeed.
    {
        ScopedEnvVar pooling("MC_TCP_ENABLE_CONNECTION_POOL", "1");
        ScopedEnvVar legacy("MC_TCP_PROTO", "1");
        EngineHandle h;
        h.init(P2PHANDSHAKE, "127.0.0.2:17994", 2 * kSmallLength, {},
               /*configure_pool_env=*/false);
        ASSERT_TRUE(h.ok);
        auto* source = static_cast<char*>(h.pool) + kSmallLength;
        memset(source, 0x4b, kSmallLength);
        auto request = makeWriteRequest(h, kSmallLength);
        request.source = source;
        auto zero_request = request;
        zero_request.length = 0;

        const auto batch = h.engine->allocateBatchID(2);
        EXPECT_TRUE(h.engine->submitReceiverVisibleWrite(batch, {request})
                        .IsProtocolUnsupported());
        EXPECT_TRUE(h.engine->submitReceiverVisibleWrite(batch, {zero_request})
                        .IsProtocolUnsupported());
        EXPECT_TRUE(h.engine->submitReceiverVisibleWrite(batch, {}).ok());
        EXPECT_TRUE(Transport::toBatchDesc(batch).task_list.empty());
        EXPECT_EQ(static_cast<char*>(h.pool)[0], 0);
        EXPECT_TRUE(h.engine->freeBatchID(batch).ok());
        EXPECT_EQ(runOne(h.engine.get(), request),
                  TransferStatusEnum::COMPLETED);
    }
    // Legacy v1 peer (ProtocolUnsupported -> succeeds after upgrade to v2),
    // mixed v2+v1 batch, READ / mixed WRITE+READ batch, producer_event
    // (NotImplemented), and non-TCP routes (NotSupportedTransport).
    {
        ScopedEnvVar pooling("MC_TCP_ENABLE_CONNECTION_POOL", "1");
        LocalHttpMetadataServer metadata_server;
        ASSERT_TRUE(metadata_server.ok());
        EngineHandle v2, v2_peer, legacy_peer;
        v2.init(metadata_server.uri(), "127.0.0.2:17995", 2 * kSmallLength, {},
                /*configure_pool_env=*/false);
        v2_peer.init(metadata_server.uri(), "127.0.0.2:17986", kSmallLength, {},
                     /*configure_pool_env=*/false);
        legacy_peer.init(metadata_server.uri(), "127.0.0.2:17996", kSmallLength,
                         {}, /*configure_pool_env=*/false);
        ASSERT_TRUE(v2.ok && v2_peer.ok && legacy_peer.ok);
        const auto v2_peer_id = v2.engine->openSegment("127.0.0.2:17986");
        ASSERT_NE(v2_peer_id, static_cast<Transport::SegmentHandle>(-1));
        const auto legacy_id = v2.engine->openSegment("127.0.0.2:17996");
        ASSERT_NE(legacy_id, static_cast<Transport::SegmentHandle>(-1));
        {
            auto current =
                v2.engine->getMetadata()->getSegmentDescByID(legacy_id);
            ASSERT_NE(current, nullptr);
            auto downgraded = *current;
            downgraded.tcp_proto_version = 1;
            ASSERT_EQ(v2.engine->getMetadata()->updateSegmentDesc(current->name,
                                                                  downgraded),
                      0);
            ASSERT_EQ(v2.engine->syncSegmentCache(current->name), 0);
        }

        auto* source = static_cast<char*>(v2.pool) + kSmallLength;
        memset(source, 0x5c, kSmallLength);
        auto v2_write = makeWriteRequest(v2, kSmallLength);
        v2_write.source = source;
        TransferRequest v2_peer_write = v2_write;
        v2_peer_write.target_id = v2_peer_id;
        v2_peer_write.target_offset = v2_peer.remote_base;
        auto read_req = makeReadRequest(v2, source, kSmallLength);
        TransferRequest legacy_write = v2_write;
        legacy_write.target_id = legacy_id;
        legacy_write.target_offset = legacy_peer.remote_base;
        TransferRequest legacy_zero = legacy_write;
        legacy_zero.length = 0;
        TransferRequest event_write = v2_write;
        int dummy_event = 1;
        event_write.producer_event = &dummy_event;

        const auto batch = v2.engine->allocateBatchID(3);
        EXPECT_TRUE(v2.engine->submitReceiverVisibleWrite(batch, {legacy_write})
                        .IsProtocolUnsupported());
        EXPECT_TRUE(v2.engine->submitReceiverVisibleWrite(batch, {legacy_zero})
                        .IsProtocolUnsupported());
        EXPECT_TRUE(
            v2.engine
                ->submitReceiverVisibleWrite(batch, {v2_write, legacy_write})
                .IsProtocolUnsupported());
        EXPECT_TRUE(v2.engine->submitReceiverVisibleWrite(batch, {event_write})
                        .IsNotImplemented());
        EXPECT_TRUE(v2.engine->submitReceiverVisibleWrite(batch, {read_req})
                        .IsInvalidArgument());
        EXPECT_TRUE(
            v2.engine->submitReceiverVisibleWrite(batch, {v2_write, read_req})
                .IsInvalidArgument());

        // Install an actual non-TCP transport ("shm") alongside TCP so
        // selectTransports() succeeds with a real ShmTransport* and exercises
        // per-transport fail-closed validation on single and mixed routes.
        // Done after the TCP-only assertions above because
        // ShmTransport::install rewrites the local segment's protocol to "shm"
        // when ENABLE_MULTI_PROTOCOL is off.
        ASSERT_NE(v2.engine->installTransport("shm", nullptr), nullptr);
        auto shm_desc =
            *v2.engine->getMetadata()->getSegmentDescByID(v2.segment_id);
        shm_desc.name = "127.0.0.2:17989";
        shm_desc.protocol = "shm";
        ASSERT_EQ(v2.engine->getMetadata()->updateSegmentDesc(shm_desc.name,
                                                              shm_desc),
                  0);
        const auto shm_id = v2.engine->openSegment(shm_desc.name);
        ASSERT_NE(shm_id, static_cast<Transport::SegmentHandle>(-1));
        TransferRequest shm_write = v2_write;
        shm_write.target_id = shm_id;
        EXPECT_TRUE(v2.engine->submitReceiverVisibleWrite(batch, {shm_write})
                        .IsNotSupportedTransport());
        // Mixed TCP (v1 remote segment, whose protocol stays "tcp" even after
        // ShmTransport::install) + SHM route exercises the multi-transport
        // validation branch in first-seen order without mutating the batch.
        EXPECT_TRUE(
            v2.engine
                ->submitReceiverVisibleWrite(batch, {legacy_write, shm_write})
                .IsProtocolUnsupported());
        // Interleaved {TCP v2, SHM, TCP v1} exercises appending a non-adjacent
        // entry to an existing transport group in MultiTransport.
        EXPECT_TRUE(v2.engine
                        ->submitReceiverVisibleWrite(
                            batch, {v2_peer_write, shm_write, legacy_write})
                        .IsProtocolUnsupported());
        EXPECT_TRUE(
            v2.engine
                ->submitReceiverVisibleWrite(batch, {shm_write, legacy_write})
                .IsNotSupportedTransport());
        EXPECT_TRUE(Transport::toBatchDesc(batch).task_list.empty());
        EXPECT_EQ(static_cast<char*>(v2.pool)[0], 0);
        EXPECT_EQ(static_cast<char*>(v2_peer.pool)[0], 0);
        EXPECT_EQ(static_cast<char*>(legacy_peer.pool)[0], 0);

        // Upgrading the legacy peer back to v2 makes it eligible again without
        // recreating the engine; verify both mixed TCP v2 + SHM orders fail
        // closed with NotSupportedTransport before submitting the pure TCP v2
        // write.
        {
            auto current =
                v2.engine->getMetadata()->getSegmentDescByID(legacy_id);
            ASSERT_NE(current, nullptr);
            auto upgraded = *current;
            upgraded.tcp_proto_version = 2;
            ASSERT_EQ(v2.engine->getMetadata()->updateSegmentDesc(current->name,
                                                                  upgraded),
                      0);
            ASSERT_EQ(v2.engine->syncSegmentCache(current->name), 0);
        }
        EXPECT_TRUE(
            v2.engine
                ->submitReceiverVisibleWrite(batch, {legacy_write, shm_write})
                .IsNotSupportedTransport());
        EXPECT_TRUE(v2.engine
                        ->submitReceiverVisibleWrite(
                            batch, {v2_peer_write, shm_write, legacy_write})
                        .IsNotSupportedTransport());
        EXPECT_TRUE(
            v2.engine
                ->submitReceiverVisibleWrite(batch, {shm_write, legacy_write})
                .IsNotSupportedTransport());
        EXPECT_TRUE(Transport::toBatchDesc(batch).task_list.empty());
        EXPECT_EQ(static_cast<char*>(legacy_peer.pool)[0], 0);
        ASSERT_TRUE(
            v2.engine->submitReceiverVisibleWrite(batch, {legacy_write}).ok());
        TransferStatus upgraded_status;
        ASSERT_TRUE(waitForTaskTerminal(v2.engine.get(), batch,
                                        std::chrono::seconds(5),
                                        &upgraded_status.s));
        EXPECT_EQ(upgraded_status.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(memcmp(legacy_peer.pool, source, kSmallLength), 0);
        const auto freed = v2.engine->freeBatchID(batch);
        EXPECT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
    }
}

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
TEST(TcpWriteVisibilityTest, ReceiverVisibleWriteRejectsMetadataDowngrade) {
    struct SyncDowngradeContext {
        TransferEngine* engine = nullptr;
        std::string segment_name;
        TransferMetadata::SegmentDesc downgraded;
        std::atomic<int> call_count{0};
        int trigger_on_call = 0;
    };
    static std::atomic<SyncDowngradeContext*> active_ctx{nullptr};
    struct ScopedSyncDowngradeHook {
        explicit ScopedSyncDowngradeHook(SyncDowngradeContext* ctx) {
            active_ctx.store(ctx, std::memory_order_release);
            tcpTransportSetStartTransferMetadataHookForTest([]() noexcept {
                try {
                    auto* c = active_ctx.load(std::memory_order_acquire);
                    if (!c) return;
                    if (c->call_count.fetch_add(1, std::memory_order_acq_rel) ==
                        c->trigger_on_call) {
                        (void)c->engine->getMetadata()->updateSegmentDesc(
                            c->segment_name, c->downgraded);
                        (void)c->engine->syncSegmentCache(c->segment_name);
                    }
                } catch (...) {
                }
            });
        }
        ~ScopedSyncDowngradeHook() {
            tcpTransportSetStartTransferMetadataHookForTest(nullptr);
            active_ctx.store(nullptr, std::memory_order_release);
        }
    };

    // Grouped sequence where authoritative metadata downgrades to v1 via
    // syncSegmentCache between slice 0 and slice 1 (both non-zero and
    // zero-length second slice must fail closed).
    ScopedEnvVar pooling("MC_TCP_ENABLE_CONNECTION_POOL", "1");
    for (size_t second_length : {kSmallLength, size_t(0)}) {
        LocalHttpMetadataServer metadata_server;
        ASSERT_TRUE(metadata_server.ok());
        const std::string logical_peer = "127.0.0.2:17997";
        EngineHandle target;
        target.init(metadata_server.uri(), logical_peer, 4 * kSmallLength, {},
                    /*configure_pool_env=*/false);
        ASSERT_TRUE(target.ok);
        // Declare hook and context before `h` so `h` shuts down and joins its
        // I/O threads while `ctx` and `hook` are still alive.
        SyncDowngradeContext ctx;
        ScopedSyncDowngradeHook hook(nullptr);
        EngineHandle h;
        h.init(metadata_server.uri(), "127.0.0.2:17998", 4 * kSmallLength,
               logical_peer, /*configure_pool_env=*/false);
        ASSERT_TRUE(h.ok);
        auto current =
            h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
        ASSERT_NE(current, nullptr);
        ASSERT_GE(current->tcp_proto_version, 2);

        ctx.engine = h.engine.get();
        ctx.segment_name = current->name;
        ctx.downgraded = *current;
        ctx.downgraded.tcp_proto_version = 1;
        ctx.trigger_on_call = 0;

        auto* base = static_cast<char*>(target.pool);
        auto* src0 = static_cast<char*>(h.pool) + 2 * kSmallLength;
        auto* src1 = static_cast<char*>(h.pool) + 3 * kSmallLength;
        memset(base, 0x00, 2 * kSmallLength);
        memset(src0, 0x51, kSmallLength);
        memset(src1, 0x52, kSmallLength);
        auto req0 = makeWriteRequest(h, kSmallLength, h.remote_base);
        req0.source = src0;
        req0.task_group_id = 7;
        auto req1 =
            makeWriteRequest(h, second_length, h.remote_base + kSmallLength);
        req1.source = src1;
        req1.task_group_id = 7;

        active_ctx.store(&ctx, std::memory_order_release);
        const auto batch = h.engine->allocateBatchID(2);
        ASSERT_TRUE(
            h.engine->submitReceiverVisibleWrite(batch, {req0, req1}).ok());
        ASSERT_TRUE(waitForBatchTerminal(h.engine.get(), batch, 2,
                                         std::chrono::seconds(5)));
        TransferStatus s0, s1;
        ASSERT_TRUE(h.engine->getTransferStatus(batch, 0, s0).ok());
        ASSERT_TRUE(h.engine->getTransferStatus(batch, 1, s1).ok());
        EXPECT_EQ(s0.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(s1.s, TransferStatusEnum::FAILED);
        EXPECT_EQ(base[0], 0x51);
        EXPECT_EQ(base[kSmallLength], 0x00);
        const auto freed = h.engine->freeBatchID(batch);
        EXPECT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
    }
}
#endif

TEST(TcpWriteVisibilityTest, SegmentDescEqualityComparesTcpProtoVersion) {
    TransferMetadata::SegmentDesc lhs{};
    lhs.name = "127.0.0.2:17990";
    lhs.protocol = "tcp";
    lhs.tcp_data_host = "127.0.0.2";
    lhs.tcp_data_port = 17990;
    lhs.tcp_proto_version = 1;
    TransferMetadata::SegmentDesc rhs = lhs;
    EXPECT_EQ(lhs, rhs);
    rhs.tcp_proto_version = 2;
    EXPECT_NE(lhs, rhs);

    // End-to-end metadata refresh verification: mutating only tcp_proto_version
    // in the authoritative metadata store without bumping metadata_version must
    // exercise SegmentDesc::operator== in both:
    //   1) shouldInstallFetchedSegmentDesc() via force-update fetch (rejecting
    //      a conflicting descriptor with unchanged non-zero metadata_version),
    //   2) syncSegmentCache()'s change detection (replacing the cached snapshot
    //      for an unversioned metadata_version == 0 update).
    ScopedEnvVar pooling("MC_TCP_ENABLE_CONNECTION_POOL", "1");
    LocalHttpMetadataServer metadata_server;
    ASSERT_TRUE(metadata_server.ok());
    const std::string remote_peer = "127.0.0.2:17990";
    EngineHandle target;
    target.init(metadata_server.uri(), remote_peer, kSmallLength);
    ASSERT_TRUE(target.ok);
    EngineHandle h;
    h.init(metadata_server.uri(), "127.0.0.2:17987", kSmallLength, remote_peer);
    ASSERT_TRUE(h.ok);
    auto before = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(before, nullptr);
    ASSERT_GE(before->tcp_proto_version, 2);
    ASSERT_GT(before->metadata_version, 0u);

    // 1) Same non-zero metadata_version with different tcp_proto_version:
    //    force_update=true overwrites the cache unless
    //    shouldInstallFetchedSegmentDesc() detects `*old_desc != *new_desc`
    //    and rejects the conflicting snapshot.
    ASSERT_TRUE(metadata_server.rewriteStoredTcpProtoVersion(
        before->name, 1, /*zero_metadata_version=*/false));
    auto conflict_rejected = h.engine->getMetadata()->getSegmentDescByID(
        h.segment_id, /*force_update=*/true);
    ASSERT_NE(conflict_rejected, nullptr);
    EXPECT_EQ(conflict_rejected.get(), before.get());
    EXPECT_EQ(conflict_rejected->tcp_proto_version, before->tcp_proto_version);

    // 2) Unversioned (metadata_version == 0) update changing only
    //    tcp_proto_version: syncSegmentCache relies solely on `*old_desc !=
    //    *desc` to install the new snapshot rather than treating it as
    //    unchanged.
    ASSERT_TRUE(metadata_server.rewriteStoredTcpProtoVersion(
        before->name, 1, /*zero_metadata_version=*/true));
    ASSERT_EQ(h.engine->syncSegmentCache(before->name), 0);
    auto after = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(after, nullptr);
    EXPECT_NE(after.get(), before.get());
    EXPECT_EQ(after->tcp_proto_version, 1);
}

// Mixed-version quadrant: a pooled legacy (v1) initiator against the current
// server still transfers data correctly over repeated exchanges on one fixed
// lane (with the old weaker WRITE completion semantics).
TEST(TcpWriteVisibilityTest,
     PooledLegacyInitiatorInteroperatesWithCurrentServer) {
    const char* env = std::getenv("MC_METADATA_SERVER");
    std::string metadata_server = env ? env : "P2PHANDSHAKE";
    // Set the process environment before the engine starts any threads, and
    // restore it only after those threads have stopped. POSIX does not require
    // setenv()/unsetenv() to synchronize with concurrent getenv() calls.
    ScopedEnvVar pooling("MC_TCP_ENABLE_CONNECTION_POOL", "1");
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "2");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "2");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "10000");
    ScopedEnvVar legacy_proto("MC_TCP_PROTO", "1");
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
    ScopedLaneHooks hooks;
#endif
    {
        EngineHandle h;
        h.init(metadata_server, "127.0.0.2:17903", 16ull << 20);
        ASSERT_TRUE(h.ok) << "engine/segment setup failed";

        char* base = (char*)h.pool;
        char* src = base + kRegionAlign;
        memset(src, 0x3C, kSmallLength);
        TransferRequest w;
        w.opcode = TransferRequest::WRITE;
        w.length = kSmallLength;
        w.source = src;
        w.target_id = h.segment_id;
        w.target_offset = h.remote_base;
        EXPECT_EQ(runOne(h.engine.get(), w), TransferStatusEnum::COMPLETED);

        // v1 completion does not guarantee destination visibility; wait for
        // the server drain before checking content.
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (memcmp(base, src, kSmallLength) != 0 &&
               std::chrono::steady_clock::now() < deadline)
            std::this_thread::yield();
        EXPECT_EQ(memcmp(base, src, kSmallLength), 0);

        // Read-back over the transport under v1 framing.
        char* dst = base + 2 * kRegionAlign;
        TransferRequest r;
        r.opcode = TransferRequest::READ;
        r.length = kSmallLength;
        r.source = dst;
        r.target_id = h.segment_id;
        r.target_offset = h.remote_base;
        EXPECT_EQ(runOne(h.engine.get(), r), TransferStatusEnum::COMPLETED);
        EXPECT_EQ(memcmp(dst, src, kSmallLength), 0);
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
        EXPECT_EQ(lane_connecting_count.load(std::memory_order_acquire), 1);
        EXPECT_LE(maximum_observed_socket_count.load(std::memory_order_acquire),
                  1u);
#endif
    }
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
    hooks.reset();
#endif
}

// A cached v2 descriptor can briefly outlive a server downgrade/restart. A
// legacy server interprets the flagged WRITE opcode as READ and sends payload
// while the client sends its body. The concurrent status read must break this
// full-duplex deadlock, and FAILED must not become visible until asio has
// released the caller-owned source buffer.
TEST(TcpWriteVisibilityTest,
     StaleV2DescriptorAgainstLegacyServerQuiescesWriteBeforeFailure) {
    const char* env = std::getenv("MC_METADATA_SERVER");
    std::string metadata_server = env ? env : "P2PHANDSHAKE";
    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17905", 8ull << 20);
    ASSERT_TRUE(h.ok) << "engine/segment setup failed";

    auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(desc, nullptr);

    LegacyReadServer legacy_server;
    ASSERT_TRUE(legacy_server.ok());
    desc->tcp_data_port = legacy_server.port();
    desc->tcp_proto_version = 2;  // deliberately stale capability advertisement

    constexpr size_t kLength = 32ull << 20;  // exceed both socket buffers
    void* source = mmap(nullptr, kLength, PROT_READ | PROT_WRITE,
                        MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(source, MAP_FAILED);
    memset(source, 0x5C, kLength);

    TransferRequest w;
    w.opcode = TransferRequest::WRITE;
    w.length = kLength;
    w.source = source;
    w.target_id = h.segment_id;
    w.target_offset = h.remote_base;

    auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(runOne(h.engine.get(), w), TransferStatusEnum::FAILED);
    auto elapsed = std::chrono::steady_clock::now() - start;
    // The fake legacy peer waits up to 8s for the old mutual-write deadlock.
    // Leave generous CI headroom while still proving the concurrent-read path.
    EXPECT_LT(elapsed, std::chrono::seconds(3));

    // Terminal status is the source-buffer lifetime boundary. Protecting the
    // pages immediately after FAILED would crash if an async_write still owned
    // them and attempted further progress.
    ASSERT_EQ(mprotect(source, kLength, PROT_NONE), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    ASSERT_EQ(mprotect(source, kLength, PROT_READ | PROT_WRITE), 0);
    ASSERT_EQ(munmap(source, kLength), 0);

    legacy_server.join();
    EXPECT_TRUE(legacy_server.sawFlaggedWrite());
}

// A stale v2 descriptor can also point at a legacy server with a request
// SHORTER than a status frame (1-7 bytes). The v1 peer treats the flagged
// opcode as READ, streams fewer than 8 "payload" bytes, and then keeps the
// connection open waiting for the next header — no EOF ever arrives, and for
// WRITE it is symmetrically stuck parsing our body bytes as a partial
// header. Without a status-frame deadline both directions wait forever;
// with it they must fail, and only after actually waiting the deadline out
// (an early failure would mean something else broke).
TEST(TcpWriteVisibilityTest, StaleV2DescriptorShortRequestFailsWithinDeadline) {
    ScopedEnvVar fast_deadline("MC_TCP_STATUS_TIMEOUT_SEC", "2");
    const char* env = std::getenv("MC_METADATA_SERVER");
    std::string metadata_server = env ? env : "P2PHANDSHAKE";
    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17906", 8ull << 20);
    ASSERT_TRUE(h.ok) << "engine/segment setup failed";

    auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(desc, nullptr);
    desc->tcp_proto_version = 2;  // deliberately stale capability advertisement

    char buf[4] = {0x11, 0x22, 0x33, 0x44};
    for (auto opcode : {TransferRequest::WRITE, TransferRequest::READ}) {
        // One server per direction: the previous connection was (correctly)
        // discarded rather than re-pooled, so each request dials anew.
        LegacyReadServer legacy_server(/*keep_open=*/true);
        ASSERT_TRUE(legacy_server.ok());
        desc->tcp_data_port = legacy_server.port();

        TransferRequest r;
        r.opcode = opcode;
        r.length = sizeof(buf);
        r.source = buf;
        r.target_id = h.segment_id;
        r.target_offset = h.remote_base;

        auto start = std::chrono::steady_clock::now();
        EXPECT_EQ(runOne(h.engine.get(), r), TransferStatusEnum::FAILED)
            << "opcode " << static_cast<int>(opcode);
        auto elapsed = std::chrono::steady_clock::now() - start;
        EXPECT_GE(elapsed, std::chrono::seconds(1))
            << "failure arrived before the status deadline could have fired; "
               "the wrong path failed (opcode "
            << static_cast<int>(opcode) << ")";
        EXPECT_LT(elapsed, std::chrono::seconds(6))
            << "deadline did not bound the stale-descriptor wait (opcode "
            << static_cast<int>(opcode) << ")";
        legacy_server.join();
    }
}

TEST(TcpWriteVisibilityTest, PerPeerLaneAndQueueBoundsHoldUnderLoad) {
    constexpr int kRounds = 3;
    constexpr int kRequestCount = 32;
    constexpr size_t kLength = 64 * 1024;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "2");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "64");
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    for (int round = 0; round < kRounds; ++round) {
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
        ScopedLaneHooks hooks;
#endif
        HoldingWriteServer fake_peer;
        ASSERT_TRUE(fake_peer.ok()) << "round " << round;

        EngineHandle h;
        h.init(metadata_server, "127.0.0.2:" + std::to_string(17907 + round),
               kLength);
        ASSERT_TRUE(h.ok) << "engine/segment setup failed in round " << round;

        auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
        ASSERT_NE(desc, nullptr);
        desc->tcp_data_port = fake_peer.port();
        desc->tcp_proto_version = 2;

        memset(h.pool, 0x4D + round, kLength);
        std::vector<TransferRequest> requests(kRequestCount);
        for (auto& request : requests) {
            request.opcode = TransferRequest::WRITE;
            request.length = kLength;
            request.source = h.pool;
            request.target_id = h.segment_id;
            request.target_offset = h.remote_base;
        }

        auto batch_id = h.engine->allocateBatchID(kRequestCount);
        Status submission = h.engine->submitTransfer(batch_id, requests);
        ASSERT_TRUE(submission.ok()) << "round " << round;

        EXPECT_TRUE(fake_peer.waitForAccepted(2, std::chrono::seconds(5)))
            << "round " << round << " accepted only "
            << fake_peer.acceptedCount() << " connections";
        // Give any incorrectly uncapped attempts time to reach accept().
        std::this_thread::sleep_for(std::chrono::milliseconds(250));
        EXPECT_LE(fake_peer.maxAcceptedCount(), 2)
            << "per-peer lane count exceeded in round " << round;
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
        EXPECT_LE(maximum_observed_queue_depth.load(std::memory_order_acquire),
                  64u);
        EXPECT_LE(maximum_observed_socket_count.load(std::memory_order_acquire),
                  2u);
        EXPECT_FALSE(
            connecting_lane_had_current.load(std::memory_order_acquire));
#endif

        fake_peer.closePeer();

        std::vector<TransferStatusEnum> final_states(
            kRequestCount, TransferStatusEnum::WAITING);
        bool status_query_failed = false;
        bool all_terminal = false;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(20);
        while (!all_terminal && std::chrono::steady_clock::now() < deadline) {
            all_terminal = true;
            for (int i = 0; i < kRequestCount; ++i) {
                if (final_states[i] == TransferStatusEnum::COMPLETED ||
                    final_states[i] == TransferStatusEnum::FAILED)
                    continue;

                TransferStatus status;
                status.s = TransferStatusEnum::WAITING;
                Status query = h.engine->getTransferStatus(batch_id, i, status);
                if (!query.ok()) {
                    status_query_failed = true;
                    all_terminal = false;
                    continue;
                }
                final_states[i] = status.s;
                if (status.s != TransferStatusEnum::COMPLETED &&
                    status.s != TransferStatusEnum::FAILED)
                    all_terminal = false;
            }
            if (!all_terminal)
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        EXPECT_FALSE(status_query_failed) << "round " << round;
        EXPECT_TRUE(all_terminal) << "round " << round;
        for (int i = 0; i < kRequestCount; ++i) {
            EXPECT_NE(final_states[i], TransferStatusEnum::WAITING)
                << "request " << i << " remained WAITING in round " << round;
            EXPECT_TRUE(final_states[i] == TransferStatusEnum::COMPLETED ||
                        final_states[i] == TransferStatusEnum::FAILED)
                << "request " << i << " was not terminal in round " << round;
        }
        if (all_terminal) (void)h.engine->freeBatchID(batch_id);
    }
}

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
TEST(TcpWriteVisibilityTest,
     FailedLaneReconnectsWhileSiblingLaneRemainsUsable) {
    constexpr int kRequestCount = 3;
    constexpr size_t kLength = 64 * 1024;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "2");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "8");
    ScopedEnvVar status_timeout("MC_TCP_STATUS_TIMEOUT_SEC", "30");
    ScopedLaneHooks hooks;
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17931", kLength);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    memset(h.pool, 0x6B, kLength);
    const TransferRequest request = makeWriteRequest(h, kLength);
    std::vector<TransferRequest> requests(kRequestCount, request);
    const auto batch_id = h.engine->allocateBatchID(kRequestCount);
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, requests).ok());

    ASSERT_TRUE(fake_peer.waitForAccepted(2, std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_busy_count.load(std::memory_order_acquire) >= 2; },
        std::chrono::seconds(5)));
    ASSERT_EQ(fake_peer.activeAcceptedCount(), 2);

    // Drop one busy lane while the sibling remains busy and therefore usable.
    // The third request remains queued and must be pulled by a replacement
    // connection for the failed lane, without entering peer-wide cooldown.
    ASSERT_TRUE(fake_peer.closeOneAccepted());
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_terminal_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));
    ASSERT_TRUE(fake_peer.waitForAccepted(3, std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] {
            return lane_connecting_count.load(std::memory_order_acquire) >= 3 &&
                   lane_busy_count.load(std::memory_order_acquire) >= 3;
        },
        std::chrono::seconds(5)));

    EXPECT_EQ(fake_peer.activeAcceptedCount(), 2);
    EXPECT_EQ(cooldown_started_count.load(std::memory_order_acquire), 0);
    EXPECT_GE(retry_armed_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(session_failure_count.load(std::memory_order_acquire), 1);
    EXPECT_LE(maximum_observed_socket_count.load(std::memory_order_acquire),
              2u);

    fake_peer.closePeer();
    ASSERT_TRUE(waitForBatchTerminal(h.engine.get(), batch_id, kRequestCount,
                                     std::chrono::seconds(10)));
    expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);

    hooks.reset();
    (void)h.engine->freeBatchID(batch_id);
}

TEST(TcpWriteVisibilityTest,
     ConnectFailedLaneRetriesWhileSiblingLaneRemainsUsable) {
    constexpr int kRequestCount = 2;
    constexpr size_t kLength = 64 * 1024;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "2");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "8");
    ScopedEnvVar status_timeout("MC_TCP_STATUS_TIMEOUT_SEC", "30");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/false,
                          /*block_after_busy=*/false,
                          /*block_retry=*/false,
                          /*block_retry_armed=*/false,
                          /*block_admission=*/false,
                          /*fail_second_connect=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17935", kLength);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    memset(h.pool, 0x6C, kLength);
    const TransferRequest request = makeWriteRequest(h, kLength);
    std::vector<TransferRequest> requests(kRequestCount, request);
    const auto batch_id = h.engine->allocateBatchID(kRequestCount);
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, requests).ok());

    ASSERT_TRUE(fake_peer.waitForAccepted(2, std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] {
            return lane_connect_injection_call_count.load(
                       std::memory_order_acquire) >= 3 &&
                   lane_busy_count.load(std::memory_order_acquire) >= 2;
        },
        std::chrono::seconds(5)));

    EXPECT_EQ(fake_peer.activeAcceptedCount(), 2);
    EXPECT_EQ(lane_connect_injection_call_count.load(std::memory_order_acquire),
              3);
    EXPECT_EQ(cooldown_started_count.load(std::memory_order_acquire), 0);
    EXPECT_GE(retry_armed_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(connect_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_LE(maximum_observed_socket_count.load(std::memory_order_acquire),
              2u);

    fake_peer.closePeer();
    ASSERT_TRUE(waitForBatchTerminal(h.engine.get(), batch_id, kRequestCount,
                                     std::chrono::seconds(10)));
    expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);

    hooks.reset();
    (void)h.engine->freeBatchID(batch_id);
}

TEST(TcpWriteVisibilityTest, DirtyLastUsableLaneStartsFreshConnectRound) {
    constexpr int kRequestCount = 2;
    constexpr size_t kLength = 64 * 1024;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "8");
    ScopedEnvVar status_timeout("MC_TCP_STATUS_TIMEOUT_SEC", "30");
    ScopedLaneHooks hooks;
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17936", kLength);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    memset(h.pool, 0x6E, kLength);
    const TransferRequest request = makeWriteRequest(h, kLength);
    const std::vector<TransferRequest> requests(kRequestCount, request);
    const auto batch_id = h.engine->allocateBatchID(kRequestCount);
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, requests).ok());

    ASSERT_TRUE(fake_peer.waitForAccepted(1, std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_busy_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));
    ASSERT_EQ(fake_peer.activeAcceptedCount(), 1);

    // The only established lane fails while another request is still queued.
    // Because this round had a successful connection, the queued request must
    // get a fresh connect round instead of being failed as CONNECT_FAILED.
    ASSERT_TRUE(fake_peer.closeOneAccepted());
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_terminal_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));
    ASSERT_TRUE(fake_peer.waitForAccepted(2, std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_busy_count.load(std::memory_order_acquire) >= 2; },
        std::chrono::seconds(5)));

    EXPECT_EQ(fake_peer.activeAcceptedCount(), 1);
    EXPECT_EQ(connect_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_GE(session_failure_count.load(std::memory_order_acquire), 1);
    EXPECT_LE(maximum_observed_socket_count.load(std::memory_order_acquire),
              1u);

    fake_peer.closePeer();
    ASSERT_TRUE(waitForBatchTerminal(h.engine.get(), batch_id, kRequestCount,
                                     std::chrono::seconds(10)));
    expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);

    hooks.reset();
    (void)h.engine->freeBatchID(batch_id);
}

TEST(TcpWriteVisibilityTest,
     ReconnectProbePrefersNeverTriedLanesOverFailedLane) {
    constexpr int kRequestCount = 5;
    constexpr size_t kLength = 64 * 1024;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "4");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "8");
    ScopedEnvVar status_timeout("MC_TCP_STATUS_TIMEOUT_SEC", "30");
    ScopedLaneHooks hooks;
    tcpTransportSetLaneConnectFailureInjectionHookForTest(
        failLaneOneAndTwoConnectAttempt);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17937", kLength);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    memset(h.pool, 0x6D, kLength);
    const TransferRequest request = makeWriteRequest(h, kLength);
    const std::vector<TransferRequest> requests(kRequestCount, request);
    const auto batch_id = h.engine->allocateBatchID(kRequestCount);
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, requests).ok());

    // Lanes 1 and 2 fail on every probe. A starvation-prone selector retries
    // lane 1 forever and never reaches the other retryable lane or lane 3.
    // Each lane gets one probe per round, so lanes 0 and 3 are accepted.
    ASSERT_TRUE(fake_peer.waitForAccepted(2, std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] {
            return lane_connect_injection_call_count.load(
                       std::memory_order_acquire) >= 4;
        },
        std::chrono::seconds(5)));
    EXPECT_EQ(fake_peer.activeAcceptedCount(), 2);
    EXPECT_GE(lane_connect_injection_call_count.load(std::memory_order_acquire),
              4);
    EXPECT_LE(maximum_observed_socket_count.load(std::memory_order_acquire),
              4u);

    fake_peer.closePeer();
    ASSERT_TRUE(waitForBatchTerminal(h.engine.get(), batch_id, kRequestCount,
                                     std::chrono::seconds(10)));
    expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);

    hooks.reset();
    (void)h.engine->freeBatchID(batch_id);
}
#endif

TEST(TcpWriteVisibilityTest,
     QueuedWorkAndBusyLanesCompleteExactlyOnceDuringShutdown) {
    constexpr int kRequestCount = 16;
    constexpr size_t kLength = 64 * 1024;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "2");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "64");
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
    ScopedLaneHooks hooks;
#endif
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17920", kLength);
    ASSERT_TRUE(h.ok);

    auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(desc, nullptr);
    desc->tcp_data_port = fake_peer.port();
    desc->tcp_proto_version = 2;

    memset(h.pool, 0x5A, kLength);
    std::vector<TransferRequest> requests(kRequestCount);
    for (auto& request : requests) {
        request.opcode = TransferRequest::WRITE;
        request.length = kLength;
        request.source = h.pool;
        request.target_id = h.segment_id;
        request.target_offset = h.remote_base;
    }

    auto batch_id = h.engine->allocateBatchID(kRequestCount);
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, requests).ok());
    ASSERT_TRUE(fake_peer.waitForAccepted(2, std::chrono::seconds(5)));
    EXPECT_LE(fake_peer.maxAcceptedCount(), 2);

    const auto start = std::chrono::steady_clock::now();
    h.engine.reset();
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_LT(elapsed, std::chrono::seconds(5));
    expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
    EXPECT_EQ(lane_shutdown_clean_count.load(std::memory_order_acquire), 1);
    EXPECT_LE(maximum_observed_queue_depth.load(std::memory_order_acquire),
              64u);
    EXPECT_LE(maximum_observed_socket_count.load(std::memory_order_acquire),
              2u);
    hooks.reset();
#endif
    reclaimBatchDescAfterEngineShutdownForTest(batch_id);
}

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
TEST(TcpWriteVisibilityTest,
     ConnectingLaneShutdownDetachesOwnershipAndIgnoresLateHandler) {
    constexpr size_t kLength = 64 * 1024;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "8");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17921", kLength);
    ASSERT_TRUE(h.ok);

    auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(desc, nullptr);
    desc->tcp_data_port = fake_peer.port();
    desc->tcp_proto_version = 2;

    TransferRequest request;
    request.opcode = TransferRequest::WRITE;
    request.length = kLength;
    request.source = h.pool;
    request.target_id = h.segment_id;
    request.target_offset = h.remote_base;
    auto batch_id = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, {request}).ok());

    ASSERT_TRUE(waitForPredicate(
        [] {
            return lane_connect_handler_entered.load(std::memory_order_acquire);
        },
        std::chrono::seconds(5)));
    EXPECT_FALSE(connecting_lane_had_current.load(std::memory_order_acquire));

    auto engine = std::move(h.engine);
    auto destruction =
        std::async(std::launch::async,
                   [engine = std::move(engine)]() mutable { engine.reset(); });

    // Let shutdown invalidate the lane epoch before the blocked resolve
    // handler returns. io_context::stop() cannot interrupt that handler, so
    // destruction must wait for this explicit release and then join it.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(destruction.wait_for(std::chrono::milliseconds(0)),
              std::future_status::timeout);
    releaseLaneConnectHandler();

    ASSERT_EQ(destruction.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    destruction.get();

    expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);
    EXPECT_EQ(lane_shutdown_clean_count.load(std::memory_order_acquire), 1);
    EXPECT_GE(late_lane_handler_count.load(std::memory_order_acquire), 1);
    EXPECT_LE(maximum_observed_socket_count.load(std::memory_order_acquire),
              1u);
    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(batch_id);
}

TEST(TcpWriteVisibilityTest,
     ReconnectRoundsAreRateLimitedAndCooldownQueueIsBounded) {
    constexpr int kCooldownRequestCount = 4;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "3");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "1");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "500");
    ScopedLaneHooks hooks;
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    UnavailableTcpPeer unavailable_peer;
    ASSERT_TRUE(unavailable_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17925", 64 * 1024);
    ASSERT_TRUE(h.ok);

    auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(desc, nullptr);
    desc->tcp_data_port = unavailable_peer.port();
    desc->tcp_proto_version = 2;

    TransferRequest request;
    request.opcode = TransferRequest::WRITE;
    request.length = 1;
    request.source = h.pool;
    request.target_id = h.segment_id;
    request.target_offset = h.remote_base;

    const auto first_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(first_batch, {request}).ok());
    ASSERT_TRUE(waitForBatchTerminal(h.engine.get(), first_batch, 1,
                                     std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] {
            return cooldown_started_count.load(std::memory_order_acquire) >= 1;
        },
        std::chrono::seconds(2)));
    EXPECT_EQ(lane_connecting_count.load(std::memory_order_acquire), 1);

    std::vector<TransferRequest> cooldown_requests(kCooldownRequestCount,
                                                   request);
    const auto cooldown_batch =
        h.engine->allocateBatchID(kCooldownRequestCount);
    ASSERT_TRUE(
        h.engine->submitTransfer(cooldown_batch, cooldown_requests).ok());
    ASSERT_TRUE(waitForPredicate(
        [] { return retry_armed_count.load(std::memory_order_acquire) == 1; },
        std::chrono::seconds(2)));

    // The first three requests enter the work queue; the fourth waits in the
    // pending-admission FIFO instead of failing synchronously. No second
    // connection round starts before the retry timer.
    for (int task_id = 0; task_id < 3; ++task_id) {
        TransferStatus status;
        status.s = TransferStatusEnum::WAITING;
        ASSERT_TRUE(
            h.engine->getTransferStatus(cooldown_batch, task_id, status).ok());
        EXPECT_EQ(status.s, TransferStatusEnum::WAITING);
    }
    TransferStatus overflow_status;
    overflow_status.s = TransferStatusEnum::WAITING;
    ASSERT_TRUE(
        h.engine->getTransferStatus(cooldown_batch, 3, overflow_status).ok());
    EXPECT_EQ(overflow_status.s, TransferStatusEnum::WAITING);
    EXPECT_EQ(queue_full_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(admission_pending_count.load(std::memory_order_acquire), 1);
    EXPECT_LE(maximum_observed_queue_depth.load(std::memory_order_acquire), 3u);
    ASSERT_TRUE(waitForPredicate(
        [] {
            return queue_timeout_failure_count.load(
                       std::memory_order_acquire) == 1;
        },
        std::chrono::seconds(2)));
    EXPECT_EQ(lane_connecting_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(retry_armed_count.load(std::memory_order_acquire), 1);

    ASSERT_TRUE(waitForBatchTerminal(h.engine.get(), cooldown_batch,
                                     kCooldownRequestCount,
                                     std::chrono::seconds(5)));
    EXPECT_EQ(retry_fired_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(retry_armed_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(lane_connecting_count.load(std::memory_order_acquire), 2);
    EXPECT_EQ(connect_failure_count.load(std::memory_order_acquire), 4);
    expectEverySliceCompletedExactlyOnceAfterShutdown(first_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(cooldown_batch);

    hooks.reset();
    (void)h.engine->freeBatchID(first_batch);
    (void)h.engine->freeBatchID(cooldown_batch);
}

TEST(TcpWriteVisibilityTest,
     RetryTimerSerializesDelayedPumpAndCooldownTransition) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "2");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/false,
                          /*block_after_busy=*/false,
                          /*block_retry=*/false,
                          /*block_retry_armed=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    UnavailableTcpPeer unavailable_peer;
    ASSERT_TRUE(unavailable_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17928", 64 * 1024);
    ASSERT_TRUE(h.ok);

    auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(desc, nullptr);
    desc->tcp_data_port = unavailable_peer.port();
    desc->tcp_proto_version = 2;

    TransferRequest request;
    request.opcode = TransferRequest::WRITE;
    request.length = 1;
    request.source = h.pool;
    request.target_id = h.segment_id;
    request.target_offset = h.remote_base;

    const auto exhausted_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(exhausted_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return cooldown_started_count.load(std::memory_order_acquire) >=
                       1 &&
                   connect_failure_count.load(std::memory_order_acquire) >= 1;
        },
        std::chrono::seconds(2)));

    const auto first_pending_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(first_pending_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return retry_armed_observer_entered.load(std::memory_order_acquire);
        },
        std::chrono::seconds(2)));

    // The worker is blocked after timer registration and outside the group
    // mutex. This admission posts a pump before the deadline; keeping the
    // worker blocked past expiry makes that pump run before the ready timer.
    const auto second_pending_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(second_pending_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return maximum_observed_queue_depth.load(
                       std::memory_order_acquire) == 2;
        },
        std::chrono::seconds(2)));
    std::this_thread::sleep_for(std::chrono::milliseconds(1200));

    EXPECT_EQ(retry_armed_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(lane_connecting_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(queue_rejection_count.load(std::memory_order_acquire), 0);
    EXPECT_LE(maximum_observed_queue_depth.load(std::memory_order_acquire), 2u);

    releaseRetryArmedObserver();
    ASSERT_TRUE(waitForPredicate(
        [] {
            return retry_fired_count.load(std::memory_order_acquire) == 1 &&
                   connect_failure_count.load(std::memory_order_acquire) == 3;
        },
        std::chrono::seconds(5)));

    h.engine.reset();
    expectEverySliceCompletedExactlyOnceAfterShutdown(exhausted_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(first_pending_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(second_pending_batch);
    EXPECT_EQ(retry_armed_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(retry_fired_count.load(std::memory_order_acquire), 1);
    // One initial attempt plus one timer-owned retry proves the delayed pump
    // neither reset an active round nor created an extra immediate attempt.
    EXPECT_EQ(lane_connecting_count.load(std::memory_order_acquire), 2);
    EXPECT_EQ(connect_failure_count.load(std::memory_order_acquire), 3);
    EXPECT_LE(maximum_observed_queue_depth.load(std::memory_order_acquire), 2u);

    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(exhausted_batch);
    reclaimBatchDescAfterEngineShutdownForTest(first_pending_batch);
    reclaimBatchDescAfterEngineShutdownForTest(second_pending_batch);
}

TEST(TcpWriteVisibilityTest,
     ShutdownWithPendingRetryTimerCompletesAcceptedWorkOnce) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "4");
    ScopedLaneHooks hooks;
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    UnavailableTcpPeer unavailable_peer;
    ASSERT_TRUE(unavailable_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17927", 64 * 1024);
    ASSERT_TRUE(h.ok);

    auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(desc, nullptr);
    desc->tcp_data_port = unavailable_peer.port();
    desc->tcp_proto_version = 2;

    TransferRequest request;
    request.opcode = TransferRequest::WRITE;
    request.length = 1;
    request.source = h.pool;
    request.target_id = h.segment_id;
    request.target_offset = h.remote_base;

    const auto exhausted_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(exhausted_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return cooldown_started_count.load(std::memory_order_acquire) >=
                       1 &&
                   connect_failure_count.load(std::memory_order_acquire) >= 1;
        },
        std::chrono::seconds(2)));

    const auto pending_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(pending_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] { return retry_armed_count.load(std::memory_order_acquire) == 1; },
        std::chrono::seconds(2)));

    const auto shutdown_start = std::chrono::steady_clock::now();
    h.engine.reset();
    EXPECT_LT(std::chrono::steady_clock::now() - shutdown_start,
              std::chrono::seconds(5));

    expectEverySliceCompletedExactlyOnceAfterShutdown(exhausted_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(pending_batch);
    EXPECT_EQ(shutdown_failure_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(retry_fired_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(lane_connecting_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(lane_shutdown_clean_count.load(std::memory_order_acquire), 1);

    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(exhausted_batch);
    reclaimBatchDescAfterEngineShutdownForTest(pending_batch);
}

TEST(TcpWriteVisibilityTest,
     ShutdownInvalidatesPendingRetryAndLateHandlerCannotReconnect) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "4");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/false,
                          /*block_after_busy=*/false,
                          /*block_retry=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    UnavailableTcpPeer unavailable_peer;
    ASSERT_TRUE(unavailable_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17926", 64 * 1024);
    ASSERT_TRUE(h.ok);

    auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(desc, nullptr);
    desc->tcp_data_port = unavailable_peer.port();
    desc->tcp_proto_version = 2;

    TransferRequest request;
    request.opcode = TransferRequest::WRITE;
    request.length = 1;
    request.source = h.pool;
    request.target_id = h.segment_id;
    request.target_offset = h.remote_base;

    const auto exhausted_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(exhausted_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return cooldown_started_count.load(std::memory_order_acquire) >=
                       1 &&
                   connect_failure_count.load(std::memory_order_acquire) >= 1;
        },
        std::chrono::seconds(2)));

    const auto pending_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(pending_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] { return retry_armed_count.load(std::memory_order_acquire) == 1; },
        std::chrono::seconds(2)));
    ASSERT_TRUE(waitForPredicate(
        [] { return retry_handler_entered.load(std::memory_order_acquire); },
        std::chrono::seconds(3)));

    auto engine = std::move(h.engine);
    auto destruction =
        std::async(std::launch::async,
                   [engine = std::move(engine)]() mutable { engine.reset(); });
    ASSERT_TRUE(waitForPredicate(
        [] {
            return shutdown_failure_count.load(std::memory_order_acquire) == 1;
        },
        std::chrono::seconds(2)));
    EXPECT_EQ(destruction.wait_for(std::chrono::milliseconds(0)),
              std::future_status::timeout);

    const int connects_before_release =
        lane_connecting_count.load(std::memory_order_acquire);
    releaseRetryHandler();
    ASSERT_EQ(destruction.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    destruction.get();

    expectEverySliceCompletedExactlyOnceAfterShutdown(exhausted_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(pending_batch);
    EXPECT_EQ(lane_connecting_count.load(std::memory_order_acquire),
              connects_before_release);
    EXPECT_EQ(retry_fired_count.load(std::memory_order_acquire), 0);
    EXPECT_GE(retry_late_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(lane_shutdown_clean_count.load(std::memory_order_acquire), 1);

    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(exhausted_batch);
    reclaimBatchDescAfterEngineShutdownForTest(pending_batch);
}

TEST(TcpWriteVisibilityTest,
     TaskGroupShutdownCompletesNotYetStartedSlicesExactlyOnce) {
    constexpr int kRequestCount = 3;
    constexpr size_t kLength = 64 * 1024;

    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "8");
    ScopedLaneHooks hooks;

    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17936", kLength);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    memset(h.pool, 0x6D, kLength);
    TransferRequest request = makeWriteRequest(h, kLength);
    request.task_group_id = 1;

    std::vector<TransferRequest> requests(kRequestCount, request);
    const auto batch_id = h.engine->allocateBatchID(kRequestCount);
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, requests).ok());

    // Task-group sequencing starts only the first Slice. Hold it BUSY so the
    // remaining Slices have been created but have not entered the lane queue.
    ASSERT_TRUE(fake_peer.waitForAccepted(1, std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_busy_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));

    h.engine.reset();

    // Shutdown must not strand the sequence tail merely because the TCP
    // io_context has already been stopped. Every pre-created Slice must become
    // terminal exactly once.
    expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);

    const auto& batch = Transport::toBatchDesc(batch_id);
    ASSERT_EQ(batch.task_list.size(), kRequestCount);
    for (size_t task_id = 0; task_id < batch.task_list.size(); ++task_id) {
        const auto& task = batch.task_list[task_id];
        const uint64_t success =
            __atomic_load_n(&task.success_slice_count, __ATOMIC_RELAXED);
        const uint64_t failed =
            __atomic_load_n(&task.failed_slice_count, __ATOMIC_RELAXED);
        const uint64_t slices =
            __atomic_load_n(&task.slice_count, __ATOMIC_RELAXED);

        EXPECT_EQ(slices, 1u) << "task " << task_id;
        EXPECT_EQ(success, 0u) << "task " << task_id;
        EXPECT_EQ(failed, 1u) << "task " << task_id;
        ASSERT_EQ(task.slice_list.size(), 1u);
        EXPECT_EQ(task.slice_list.front()->status, Transport::Slice::FAILED)
            << "task " << task_id;
    }

    EXPECT_EQ(shutdown_failure_count.load(std::memory_order_acquire),
              kRequestCount);
    EXPECT_EQ(lane_shutdown_clean_count.load(std::memory_order_acquire), 1);

    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(batch_id);
}

TEST(TcpWriteVisibilityTest, LaneTerminalTypesAreMoveOnly) {
    EXPECT_TRUE(tcpTransportLaneTypesAreMoveOnlyForTest());
}
#endif

TEST(TcpWriteVisibilityTest, OneLaneReusesCleanSocketInFifoOrder) {
    constexpr int kRequestCount = 8;
    constexpr size_t kLength = 64 * 1024;
    constexpr size_t kPoolSize = kRequestCount * kLength;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "16");
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    ReusingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17922", kPoolSize);
    ASSERT_TRUE(h.ok);

    auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(desc, nullptr);
    desc->tcp_data_port = fake_peer.port();
    desc->tcp_proto_version = 2;

    memset(h.pool, 0x6B, kLength);
    std::vector<TransferRequest> requests(kRequestCount);
    std::vector<uint64_t> expected_addresses;
    expected_addresses.reserve(kRequestCount);
    for (int i = 0; i < kRequestCount; ++i) {
        auto& request = requests[i];
        request.opcode = TransferRequest::WRITE;
        request.length = kLength;
        request.source = h.pool;
        request.target_id = h.segment_id;
        request.target_offset = h.remote_base + i * kLength;
        expected_addresses.push_back(request.target_offset);
    }

    auto batch_id = h.engine->allocateBatchID(kRequestCount);
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, requests).ok());
    ASSERT_TRUE(
        fake_peer.waitForRequests(kRequestCount, std::chrono::seconds(10)));

    for (int i = 0; i < kRequestCount; ++i) {
        TransferStatus status;
        status.s = TransferStatusEnum::WAITING;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (status.s == TransferStatusEnum::WAITING &&
               std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(h.engine->getTransferStatus(batch_id, i, status).ok());
            if (status.s == TransferStatusEnum::WAITING)
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED) << "request " << i;
    }

    EXPECT_EQ(fake_peer.acceptedCount(), 1);
    EXPECT_EQ(fake_peer.requestAddresses(), expected_addresses);
    (void)h.engine->freeBatchID(batch_id);
}

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
TEST(TcpWriteVisibilityTest,
     PendingAdmissionWaitsInsteadOfFailingSynchronously) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "1");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "2");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "10000");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17929", 64 * 1024);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto request = makeWriteRequest(h, 1);
    const auto batch_id = h.engine->allocateBatchID(2);
    const auto submit_start = std::chrono::steady_clock::now();
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, {request, request}).ok());
    const auto submit_elapsed = std::chrono::steady_clock::now() - submit_start;
    ASSERT_TRUE(waitForPredicate(
        [] {
            return lane_connect_handler_entered.load(
                       std::memory_order_acquire) &&
                   admission_pending_count.load(std::memory_order_acquire) == 1;
        },
        std::chrono::seconds(5)));

    TransferStatus pending_status;
    pending_status.s = TransferStatusEnum::WAITING;
    ASSERT_TRUE(h.engine->getTransferStatus(batch_id, 1, pending_status).ok());
    EXPECT_EQ(pending_status.s, TransferStatusEnum::WAITING);
    EXPECT_LT(submit_elapsed, std::chrono::seconds(2));
    EXPECT_EQ(queue_full_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(queue_timeout_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(maximum_observed_queue_depth.load(std::memory_order_acquire), 1u);
    EXPECT_EQ(maximum_observed_pending_depth.load(std::memory_order_acquire),
              1u);

    releaseLaneConnectHandler();
    h.engine.reset();
    expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);
    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(batch_id);
}

TEST(TcpWriteVisibilityTest, PendingAdmissionTimesOutExactlyOnce) {
    constexpr size_t kLength = 64 * 1024;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "1");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "1");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "100");
    ScopedLaneHooks hooks;
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17930", kLength);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto request = makeWriteRequest(h, kLength);
    const auto active_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(active_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_busy_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));
    ASSERT_TRUE(fake_peer.waitForAccepted(1, std::chrono::seconds(5)));

    const auto queued_batch = h.engine->allocateBatchID(1);
    const auto pending_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(queued_batch, {request}).ok());
    ASSERT_TRUE(h.engine->submitTransfer(pending_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return queue_timeout_failure_count.load(
                       std::memory_order_acquire) == 1;
        },
        std::chrono::seconds(5)));

    EXPECT_EQ(queue_full_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(admission_timer_fired_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(admission_promoted_count.load(std::memory_order_acquire), 0);
    h.engine.reset();
    expectEverySliceCompletedExactlyOnceAfterShutdown(active_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(queued_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(pending_batch);
    EXPECT_EQ(queue_timeout_failure_count.load(std::memory_order_acquire), 1);

    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(active_batch);
    reclaimBatchDescAfterEngineShutdownForTest(queued_batch);
    reclaimBatchDescAfterEngineShutdownForTest(pending_batch);
}

TEST(TcpWriteVisibilityTest, PendingAdmissionsPromoteInFifoOrder) {
    constexpr int kRequestCount = 4;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "1");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "3");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "10000");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    ReusingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17931", 64 * 1024);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    std::vector<TransferRequest> requests;
    std::vector<uint64_t> expected_addresses;
    for (int i = 0; i < kRequestCount; ++i) {
        const uint64_t address = h.remote_base + static_cast<uint64_t>(i);
        requests.push_back(makeWriteRequest(h, 1, address));
        expected_addresses.push_back(address);
    }

    const auto batch_id = h.engine->allocateBatchID(kRequestCount);
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, requests).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return lane_connect_handler_entered.load(
                       std::memory_order_acquire) &&
                   admission_pending_count.load(std::memory_order_acquire) == 3;
        },
        std::chrono::seconds(5)));
    EXPECT_EQ(maximum_observed_queue_depth.load(std::memory_order_acquire), 1u);
    EXPECT_EQ(maximum_observed_pending_depth.load(std::memory_order_acquire),
              3u);

    releaseLaneConnectHandler();
    ASSERT_TRUE(
        fake_peer.waitForRequests(kRequestCount, std::chrono::seconds(10)));
    ASSERT_TRUE(waitForBatchTerminal(h.engine.get(), batch_id, kRequestCount,
                                     std::chrono::seconds(5)));
    EXPECT_EQ(fake_peer.requestAddresses(), expected_addresses);
    EXPECT_GE(admission_promoted_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(queue_full_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(queue_timeout_failure_count.load(std::memory_order_acquire), 0);

    hooks.reset();
    (void)h.engine->freeBatchID(batch_id);
}

TEST(TcpWriteVisibilityTest, PendingAdmissionHardBoundRejectsImmediately) {
    constexpr int kRequestCount = 3;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "1");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "1");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "10000");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17923", 64 * 1024);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    std::vector<TransferRequest> requests(kRequestCount);
    for (auto& request : requests) {
        request.opcode = TransferRequest::WRITE;
        request.length = 1;
        request.source = h.pool;
        request.target_id = h.segment_id;
        request.target_offset = h.remote_base;
    }

    const auto batch_id = h.engine->allocateBatchID(kRequestCount);
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, requests).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return lane_connect_handler_entered.load(std::memory_order_acquire);
        },
        std::chrono::seconds(5)));

    EXPECT_EQ(queue_rejection_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(admission_hard_rejection_count.load(std::memory_order_acquire),
              1);
    EXPECT_EQ(queue_full_failure_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(queue_timeout_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(connect_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(maximum_observed_queue_depth.load(std::memory_order_acquire), 1u);
    EXPECT_EQ(maximum_observed_pending_depth.load(std::memory_order_acquire),
              1u);
    EXPECT_FALSE(connecting_lane_had_current.load(std::memory_order_acquire));
    for (int task_id = 0; task_id < kRequestCount; ++task_id) {
        TransferStatus status;
        status.s = TransferStatusEnum::WAITING;
        ASSERT_TRUE(
            h.engine->getTransferStatus(batch_id, task_id, status).ok());
        EXPECT_EQ(status.s, task_id == kRequestCount - 1
                                ? TransferStatusEnum::FAILED
                                : TransferStatusEnum::WAITING);
    }

    releaseLaneConnectHandler();
    h.engine.reset();
    expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);
    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(batch_id);
}

TEST(TcpWriteVisibilityTest, QueuedByteCapacityIncludesPendingAdmissions) {
    constexpr int kRequestCount = 3;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "1");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "4");
    ScopedEnvVar byte_capacity("MC_TCP_MAX_QUEUED_BYTES_PER_PEER", "2");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "10000");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17935", 64 * 1024);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto request = makeWriteRequest(h, 1);
    const auto batch_id = h.engine->allocateBatchID(kRequestCount);
    ASSERT_TRUE(
        h.engine->submitTransfer(batch_id, {request, request, request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return lane_connect_handler_entered.load(
                       std::memory_order_acquire) &&
                   admission_pending_count.load(std::memory_order_acquire) == 1;
        },
        std::chrono::seconds(5)));

    EXPECT_EQ(queue_rejection_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(admission_hard_rejection_count.load(std::memory_order_acquire),
              1);
    EXPECT_EQ(queue_full_failure_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(maximum_observed_queue_depth.load(std::memory_order_acquire), 1u);
    EXPECT_EQ(maximum_observed_pending_depth.load(std::memory_order_acquire),
              1u);
    for (int task_id = 0; task_id < kRequestCount; ++task_id) {
        TransferStatus status;
        status.s = TransferStatusEnum::WAITING;
        ASSERT_TRUE(
            h.engine->getTransferStatus(batch_id, task_id, status).ok());
        EXPECT_EQ(status.s, task_id == kRequestCount - 1
                                ? TransferStatusEnum::FAILED
                                : TransferStatusEnum::WAITING);
    }

    releaseLaneConnectHandler();
    h.engine.reset();
    expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);
    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(batch_id);
}

TEST(TcpWriteVisibilityTest, QueuedByteCapacityZeroDisablesWithoutWarning) {
    ScopedEnvVar byte_capacity("MC_TCP_MAX_QUEUED_BYTES_PER_PEER", "0");

    const bool saved_logtostderr = FLAGS_logtostderr;
    FLAGS_logtostderr = true;
    ::testing::internal::CaptureStderr();
    EngineHandle h;
    h.init(P2PHANDSHAKE, "127.0.0.2:17939", 64 * 1024);
    const std::string log = ::testing::internal::GetCapturedStderr();
    FLAGS_logtostderr = saved_logtostderr;

    ASSERT_TRUE(h.ok);
    EXPECT_EQ(log.find("Invalid MC_TCP_MAX_QUEUED_BYTES_PER_PEER"),
              std::string::npos)
        << log;
}

TEST(TcpWriteVisibilityTest, QueuedByteCapacityRejectsOversizedTransfer) {
    ScopedEnvVar byte_capacity("MC_TCP_MAX_QUEUED_BYTES_PER_PEER", "2");
    ScopedLaneHooks hooks;
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17936", 64 * 1024);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto request = makeWriteRequest(h, 3);
    const auto batch_id = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(batch_id, {request}).ok());

    TransferStatus status;
    status.s = TransferStatusEnum::WAITING;
    ASSERT_TRUE(h.engine->getTransferStatus(batch_id, 0, status).ok());
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(queue_rejection_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(admission_hard_rejection_count.load(std::memory_order_acquire),
              1);
    EXPECT_EQ(queue_full_failure_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(fake_peer.acceptedCount(), 0);

    h.engine.reset();
    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(batch_id);
}

TEST(TcpWriteVisibilityTest,
     QueuedByteRejectionDoesNotStrandAlreadyAcceptedWork) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "4");
    ScopedEnvVar byte_capacity("MC_TCP_MAX_QUEUED_BYTES_PER_PEER", "1");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    ReusingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17947", 64 * 1024);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto accepted_request = makeWriteRequest(h, 1);
    const auto accepted_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(
        h.engine->submitTransfer(accepted_batch, {accepted_request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return lane_connect_handler_entered.load(std::memory_order_acquire);
        },
        std::chrono::seconds(5)));

    // The first pump has cleared pump_scheduled, but its connect callback is
    // paused while the accepted request remains queued. Rejecting a request at
    // this point must not discard the replacement pump epoch.
    const auto oversized_request = makeWriteRequest(h, 2);
    const auto rejected_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(
        h.engine->submitTransfer(rejected_batch, {oversized_request}).ok());
    TransferStatus rejected_status;
    rejected_status.s = TransferStatusEnum::WAITING;
    ASSERT_TRUE(
        h.engine->getTransferStatus(rejected_batch, 0, rejected_status).ok());
    EXPECT_EQ(rejected_status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(queue_full_failure_count.load(std::memory_order_acquire), 1);

    releaseLaneConnectHandler();
    ASSERT_TRUE(fake_peer.waitForRequests(1, std::chrono::seconds(10)));
    ASSERT_TRUE(waitForBatchTerminal(h.engine.get(), accepted_batch, 1,
                                     std::chrono::seconds(5)));

    const auto recovery_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(
        h.engine->submitTransfer(recovery_batch, {accepted_request}).ok());
    ASSERT_TRUE(fake_peer.waitForRequests(2, std::chrono::seconds(10)));
    ASSERT_TRUE(waitForBatchTerminal(h.engine.get(), recovery_batch, 1,
                                     std::chrono::seconds(5)));

    hooks.reset();
    (void)h.engine->freeBatchID(accepted_batch);
    (void)h.engine->freeBatchID(rejected_batch);
    (void)h.engine->freeBatchID(recovery_batch);
}

TEST(TcpWriteVisibilityTest, QueuedByteCapacityReleasesWhenLaneStarts) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "1");
    ScopedEnvVar byte_capacity("MC_TCP_MAX_QUEUED_BYTES_PER_PEER", "1");
    ScopedLaneHooks hooks;
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17937", 64 * 1024);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto request = makeWriteRequest(h, 1);
    const auto active_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(active_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_busy_count.load(std::memory_order_acquire) == 1; },
        std::chrono::seconds(5)));

    const auto queued_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(queued_batch, {request}).ok());
    TransferStatus status;
    status.s = TransferStatusEnum::WAITING;
    ASSERT_TRUE(h.engine->getTransferStatus(queued_batch, 0, status).ok());
    EXPECT_EQ(status.s, TransferStatusEnum::WAITING);
    EXPECT_EQ(queue_rejection_count.load(std::memory_order_acquire), 0);

    h.engine.reset();
    expectEverySliceCompletedExactlyOnceAfterShutdown(active_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(queued_batch);
    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(active_batch);
    reclaimBatchDescAfterEngineShutdownForTest(queued_batch);
}

TEST(TcpWriteVisibilityTest, QueuedByteCapacityReleasesAfterPendingTimeout) {
    constexpr size_t kLength = 64 * 1024;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "1");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "1");
    ScopedEnvVar byte_capacity("MC_TCP_MAX_QUEUED_BYTES_PER_PEER", "131072");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "100");
    ScopedLaneHooks hooks;
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17938", kLength);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto request = makeWriteRequest(h, kLength);
    const auto active_batch = h.engine->allocateBatchID(1);
    const auto queued_batch = h.engine->allocateBatchID(1);
    const auto timed_out_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(active_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_busy_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));
    ASSERT_TRUE(fake_peer.waitForAccepted(1, std::chrono::seconds(5)));

    ASSERT_TRUE(h.engine->submitTransfer(queued_batch, {request}).ok());
    ASSERT_TRUE(h.engine->submitTransfer(timed_out_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return queue_timeout_failure_count.load(
                       std::memory_order_acquire) == 1;
        },
        std::chrono::seconds(5)));

    const auto replacement_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(replacement_batch, {request}).ok());
    TransferStatus replacement_status;
    replacement_status.s = TransferStatusEnum::WAITING;
    ASSERT_TRUE(
        h.engine->getTransferStatus(replacement_batch, 0, replacement_status)
            .ok());
    EXPECT_EQ(replacement_status.s, TransferStatusEnum::WAITING);
    EXPECT_EQ(queue_rejection_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(admission_pending_count.load(std::memory_order_acquire), 2);

    h.engine.reset();
    expectEverySliceCompletedExactlyOnceAfterShutdown(active_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(queued_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(timed_out_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(replacement_batch);
    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(active_batch);
    reclaimBatchDescAfterEngineShutdownForTest(queued_batch);
    reclaimBatchDescAfterEngineShutdownForTest(timed_out_batch);
    reclaimBatchDescAfterEngineShutdownForTest(replacement_batch);
}

TEST(TcpWriteVisibilityTest,
     ShutdownWithPendingAdmissionsAndArmedTimerCompletesOnce) {
    constexpr size_t kLength = 64 * 1024;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "1");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "1");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "10000");
    ScopedLaneHooks hooks;
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17932", kLength);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto request = makeWriteRequest(h, kLength);
    const auto active_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(active_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_busy_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));
    ASSERT_TRUE(fake_peer.waitForAccepted(1, std::chrono::seconds(5)));

    const auto queued_batch = h.engine->allocateBatchID(1);
    const auto pending_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(queued_batch, {request}).ok());
    ASSERT_TRUE(h.engine->submitTransfer(pending_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return admission_pending_count.load(std::memory_order_acquire) ==
                       1 &&
                   admission_timer_armed_count.load(
                       std::memory_order_acquire) == 1;
        },
        std::chrono::seconds(5)));

    const auto shutdown_start = std::chrono::steady_clock::now();
    h.engine.reset();
    EXPECT_LT(std::chrono::steady_clock::now() - shutdown_start,
              std::chrono::seconds(5));
    expectEverySliceCompletedExactlyOnceAfterShutdown(active_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(queued_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(pending_batch);
    EXPECT_EQ(shutdown_failure_count.load(std::memory_order_acquire), 3);
    EXPECT_EQ(queue_timeout_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(admission_promoted_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(admission_timer_fired_count.load(std::memory_order_acquire), 0);

    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(active_batch);
    reclaimBatchDescAfterEngineShutdownForTest(queued_batch);
    reclaimBatchDescAfterEngineShutdownForTest(pending_batch);
}

TEST(TcpWriteVisibilityTest,
     AdmissionTimeoutWinsBeforeCapacityReleasePreservesOneOwner) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "1");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "1");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "100");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/false,
                          /*block_after_busy=*/false,
                          /*block_retry=*/false,
                          /*block_retry_armed=*/false,
                          /*block_admission=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    ReusingWriteServer fake_peer(/*hold_first_ack=*/true);
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17933", 64 * 1024);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto request = makeWriteRequest(h, 1);
    const auto active_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(active_batch, {request}).ok());
    ASSERT_TRUE(fake_peer.waitForFirstRequest(std::chrono::seconds(5)));

    const auto queued_batch = h.engine->allocateBatchID(1);
    const auto pending_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(queued_batch, {request}).ok());
    ASSERT_TRUE(h.engine->submitTransfer(pending_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return admission_handler_entered.load(std::memory_order_acquire);
        },
        std::chrono::seconds(5)));

    // The expired timer handler is paused outside the group mutex. Make the
    // active session's capacity release ready, then let the timer and queued
    // completion contend in a deterministic order on the single io worker.
    fake_peer.releaseFirstAck();
    ASSERT_TRUE(fake_peer.waitForFirstAckSent(std::chrono::seconds(5)));
    releaseAdmissionHandler();
    ASSERT_TRUE(waitForPredicate(
        [] {
            return queue_timeout_failure_count.load(
                       std::memory_order_acquire) == 1;
        },
        std::chrono::seconds(5)));
    ASSERT_TRUE(fake_peer.waitForRequests(2, std::chrono::seconds(5)));

    h.engine.reset();
    expectEverySliceCompletedExactlyOnceAfterShutdown(active_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(queued_batch);
    expectEverySliceCompletedExactlyOnceAfterShutdown(pending_batch);
    EXPECT_EQ(queue_timeout_failure_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(queue_full_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(admission_promoted_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(admission_timer_fired_count.load(std::memory_order_acquire), 1);

    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(active_batch);
    reclaimBatchDescAfterEngineShutdownForTest(queued_batch);
    reclaimBatchDescAfterEngineShutdownForTest(pending_batch);
}

TEST(TcpWriteVisibilityTest,
     CapacityReleasePromotesBeforeDeadlineAndCancelledTimerIsLate) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "1");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "1");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "10000");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/false,
                          /*block_after_busy=*/false,
                          /*block_retry=*/false,
                          /*block_retry_armed=*/false,
                          /*block_admission=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    ReusingWriteServer fake_peer(/*hold_first_ack=*/true);
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17934", 64 * 1024);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto request = makeWriteRequest(h, 1);
    const auto active_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(active_batch, {request}).ok());
    ASSERT_TRUE(fake_peer.waitForFirstRequest(std::chrono::seconds(5)));

    const auto queued_batch = h.engine->allocateBatchID(1);
    const auto pending_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine->submitTransfer(queued_batch, {request}).ok());
    ASSERT_TRUE(h.engine->submitTransfer(pending_batch, {request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return admission_pending_count.load(std::memory_order_acquire) ==
                       1 &&
                   admission_timer_armed_count.load(
                       std::memory_order_acquire) == 1;
        },
        std::chrono::seconds(5)));

    // Completing the active exchange frees a work-queue slot before the long
    // deadline. The pump promotes the pending item, invalidates the timer
    // epoch, and cancels the now-unneeded shared admission timer.
    fake_peer.releaseFirstAck();
    ASSERT_TRUE(fake_peer.waitForFirstAckSent(std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] {
            return admission_promoted_count.load(std::memory_order_acquire) >=
                   1;
        },
        std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] {
            return admission_handler_entered.load(std::memory_order_acquire);
        },
        std::chrono::seconds(5)));
    EXPECT_EQ(queue_timeout_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(admission_timer_fired_count.load(std::memory_order_acquire), 0);

    releaseAdmissionHandler();
    ASSERT_TRUE(waitForPredicate(
        [] {
            return admission_timer_late_count.load(std::memory_order_acquire) >=
                   1;
        },
        std::chrono::seconds(5)));
    ASSERT_TRUE(fake_peer.waitForRequests(3, std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_terminal_count.load(std::memory_order_acquire) >= 3; },
        std::chrono::seconds(5)));

    h.engine.reset();
    expectEverySliceSucceededExactlyOnceAfterShutdown(active_batch);
    expectEverySliceSucceededExactlyOnceAfterShutdown(queued_batch);
    expectEverySliceSucceededExactlyOnceAfterShutdown(pending_batch);
    EXPECT_EQ(queue_timeout_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_EQ(queue_full_failure_count.load(std::memory_order_acquire), 0);
    EXPECT_GE(admission_promoted_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(admission_timer_fired_count.load(std::memory_order_acquire), 0);
    EXPECT_GE(admission_timer_late_count.load(std::memory_order_acquire), 1);

    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(active_batch);
    reclaimBatchDescAfterEngineShutdownForTest(queued_batch);
    reclaimBatchDescAfterEngineShutdownForTest(pending_batch);
}

TEST(TcpWriteVisibilityTest,
     ConcurrentAdmissionShutdownStressPreservesLaneOwnership) {
    constexpr size_t kSubmissionCount = 40;
    constexpr size_t kSubmitterCount = 4;
    constexpr size_t kQueueCapacity = 8;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "2");
    ScopedEnvVar queue_capacity("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER", "8");
    ScopedEnvVar pending_capacity("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
                                  "1");
    ScopedEnvVar admission_timeout("MC_TCP_ADMISSION_TIMEOUT_MS", "10000");
    ScopedLaneHooks hooks(/*block_first_connect_handler=*/false,
                          /*block_after_busy=*/true);
    const char* env = std::getenv("MC_METADATA_SERVER");
    const std::string metadata_server = env ? env : "P2PHANDSHAKE";

    HoldingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(metadata_server, "127.0.0.2:17924", 64 * 1024);
    ASSERT_TRUE(h.ok);

    auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(desc, nullptr);
    desc->tcp_data_port = fake_peer.port();
    desc->tcp_proto_version = 2;

    TransferRequest request;
    request.opcode = TransferRequest::WRITE;
    request.length = 1;
    request.source = h.pool;
    request.target_id = h.segment_id;
    request.target_offset = h.remote_base;

    const auto busy_batch_id = h.engine->allocateBatchID(2);
    ASSERT_TRUE(
        h.engine->submitTransfer(busy_batch_id, {request, request}).ok());
    ASSERT_TRUE(waitForPredicate(
        [] {
            return lane_connect_handler_entered.load(
                       std::memory_order_acquire) &&
                   lane_busy_count.load(std::memory_order_acquire) >= 1;
        },
        std::chrono::seconds(5)));
    ASSERT_TRUE(fake_peer.waitForAccepted(1, std::chrono::seconds(5)));

    std::vector<Transport::BatchID> batch_ids(kSubmissionCount);
    for (auto& batch_id : batch_ids) batch_id = h.engine->allocateBatchID(1);
    std::vector<std::atomic<int>> submit_results(kSubmissionCount);
    for (auto& result : submit_results) result.store(0);

    std::vector<std::thread> submitters;
    for (size_t thread_id = 0; thread_id < kSubmitterCount; ++thread_id) {
        submitters.emplace_back([&, thread_id] {
            for (size_t i = thread_id; i < kSubmissionCount;
                 i += kSubmitterCount) {
                submit_results[i].store(
                    h.engine->submitTransfer(batch_ids[i], {request}).ok() ? 1
                                                                           : -1,
                    std::memory_order_release);
            }
        });
    }
    for (auto& submitter : submitters) submitter.join();
    for (const auto& result : submit_results)
        EXPECT_EQ(result.load(std::memory_order_acquire), 1);

    EXPECT_EQ(maximum_observed_queue_depth.load(std::memory_order_acquire),
              kQueueCapacity);
    EXPECT_LE(maximum_observed_socket_count.load(std::memory_order_acquire),
              2u);
    EXPECT_FALSE(connecting_lane_had_current.load(std::memory_order_acquire));
    EXPECT_EQ(queue_rejection_count.load(std::memory_order_acquire),
              static_cast<int>(kSubmissionCount - (kQueueCapacity - 1) - 1));
    EXPECT_LE(maximum_observed_pending_depth.load(std::memory_order_acquire),
              1u);

    auto engine = std::move(h.engine);
    auto destruction =
        std::async(std::launch::async,
                   [engine = std::move(engine)]() mutable { engine.reset(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    releaseLaneConnectHandler();
    ASSERT_EQ(destruction.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    destruction.get();

    expectEverySliceCompletedExactlyOnceAfterShutdown(busy_batch_id);
    for (const auto batch_id : batch_ids)
        expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);
    EXPECT_EQ(lane_shutdown_clean_count.load(std::memory_order_acquire), 1);
    EXPECT_GE(late_lane_handler_count.load(std::memory_order_acquire), 1);

    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(busy_batch_id);
    for (const auto batch_id : batch_ids)
        reclaimBatchDescAfterEngineShutdownForTest(batch_id);
}

TEST(TcpWriteVisibilityTest,
     ProgressTimeoutWinsAgainstQueuedFinalReadCompletion) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar progress_timeout("MC_TCP_PROGRESS_TIMEOUT_SEC", "30");
    ScopedLaneHooks lane_hooks;
    ScopedSessionProgressHooks session_hooks(
        kSessionReadBodySuccess, kSessionCommitTimeoutBeforeProgress);

    EngineHandle h;
    h.init(P2PHANDSHAKE, "127.0.0.2:18052", 16ull << 20);
    ASSERT_TRUE(h.ok);

    char* source = static_cast<char*>(h.pool);
    char* first_destination = source + kRegionAlign;
    for (size_t i = 0; i < kSmallLength; ++i)
        source[i] = static_cast<char>(i * 17 + 3);

    const auto first_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(h.engine
                    ->submitTransfer(
                        first_batch,
                        {makeReadRequest(h, first_destination, kSmallLength)})
                    .ok());
    TransferStatusEnum first_status = TransferStatusEnum::WAITING;
    ASSERT_TRUE(waitForTaskTerminal(h.engine.get(), first_batch,
                                    std::chrono::seconds(5), &first_status));
    EXPECT_EQ(first_status, TransferStatusEnum::FAILED);
    expectEverySliceCompletedExactlyOnce(first_batch);
    EXPECT_EQ(session_timeout_committed_count.load(std::memory_order_acquire),
              1);
    EXPECT_EQ(session_dirty_terminal_count.load(std::memory_order_acquire), 1);
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_terminal_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));
    EXPECT_EQ(lane_terminal_socket_count.load(std::memory_order_acquire), 0);
    ASSERT_TRUE(h.engine->freeBatchID(first_batch).ok());
    EXPECT_EQ(session_terminal_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(session_dirty_terminal_count.load(std::memory_order_acquire), 1);
}

TEST(TcpWriteVisibilityTest,
     ProgressTimeoutWinsAgainstQueuedFinalWriteAndAckCompletion) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar progress_timeout("MC_TCP_PROGRESS_TIMEOUT_SEC", "30");
    ScopedLaneHooks lane_hooks;
    ScopedSessionProgressHooks session_hooks(
        kSessionWriteAckSuccess, kSessionCommitTimeoutBeforeProgress);
    ReusingWriteServer fake_peer;
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(P2PHANDSHAKE, "127.0.0.2:18053", 8ull << 20);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());
    memset(h.pool, 0x5A, kBigLength);

    const auto first_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(
        h.engine->submitTransfer(first_batch, {makeWriteRequest(h, kBigLength)})
            .ok());
    TransferStatusEnum first_status = TransferStatusEnum::WAITING;
    ASSERT_TRUE(waitForTaskTerminal(h.engine.get(), first_batch,
                                    std::chrono::seconds(5), &first_status));
    EXPECT_EQ(first_status, TransferStatusEnum::FAILED);
    expectEverySliceCompletedExactlyOnce(first_batch);
    EXPECT_EQ(session_timeout_committed_count.load(std::memory_order_acquire),
              1);
    EXPECT_EQ(session_dirty_terminal_count.load(std::memory_order_acquire), 1);
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_terminal_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));
    EXPECT_EQ(lane_terminal_socket_count.load(std::memory_order_acquire), 0);
    ASSERT_TRUE(h.engine->freeBatchID(first_batch).ok());
    EXPECT_EQ(fake_peer.acceptedCount(), 1);
    EXPECT_EQ(session_terminal_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(session_dirty_terminal_count.load(std::memory_order_acquire), 1);
}

TEST(TcpWriteVisibilityTest, ProgressBeforeDeadlineMakesOldTimerStale) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar progress_timeout("MC_TCP_PROGRESS_TIMEOUT_SEC", "30");
    ScopedSessionProgressHooks session_hooks(
        kSessionReadBodySuccess, kSessionReplayPreviousTimeoutAfterProgress);

    EngineHandle h;
    h.init(P2PHANDSHAKE, "127.0.0.2:18054", 8ull << 20);
    ASSERT_TRUE(h.ok);

    char* source = static_cast<char*>(h.pool);
    char* destination = source + kRegionAlign;
    for (size_t i = 0; i < kSmallLength; ++i)
        source[i] = static_cast<char>(i * 29 + 11);

    EXPECT_EQ(
        runOne(h.engine.get(), makeReadRequest(h, destination, kSmallLength)),
        TransferStatusEnum::COMPLETED);
    EXPECT_EQ(memcmp(destination, source, kSmallLength), 0);
    EXPECT_EQ(session_timeout_committed_count.load(std::memory_order_acquire),
              0);
    EXPECT_GE(session_timeout_stale_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(session_terminal_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(session_dirty_terminal_count.load(std::memory_order_acquire), 0);
}

TEST(TcpWriteVisibilityTest,
     ProgressTimeoutWaitsForOutstandingWriteBeforeTerminal) {
    constexpr size_t kRequestSize = 64ull << 20;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar progress_timeout("MC_TCP_PROGRESS_TIMEOUT_SEC", "1");
    ScopedSessionProgressHooks session_hooks(
        /*target_event=*/0, kSessionProgressNoAction,
        /*block_timeout_commit=*/true);
    PayloadStallingWriteServer fake_peer(/*payload_prefix_to_read=*/0);
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(P2PHANDSHAKE, "127.0.0.2:18055", kRequestSize);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto batch_id = h.engine->allocateBatchID(1);
    ASSERT_TRUE(
        h.engine->submitTransfer(batch_id, {makeWriteRequest(h, kRequestSize)})
            .ok());
    ASSERT_TRUE(fake_peer.waitForHeader(std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] {
            return session_timeout_commit_entered.load(
                std::memory_order_acquire);
        },
        std::chrono::seconds(5)));
    EXPECT_TRUE(session_timeout_commit_had_write_in_flight.load(
        std::memory_order_acquire));

    TransferStatus status;
    status.s = TransferStatusEnum::WAITING;
    ASSERT_TRUE(h.engine->getTransferStatus(batch_id, 0, status).ok());
    EXPECT_EQ(status.s, TransferStatusEnum::WAITING);
    EXPECT_EQ(session_terminal_count.load(std::memory_order_acquire), 0);

    session_hooks.releaseTimeoutCommit();
    TransferStatusEnum final_status = TransferStatusEnum::WAITING;
    ASSERT_TRUE(waitForTaskTerminal(h.engine.get(), batch_id,
                                    std::chrono::seconds(5), &final_status));
    EXPECT_EQ(final_status, TransferStatusEnum::FAILED);
    expectEverySliceCompletedExactlyOnce(batch_id);
    EXPECT_EQ(session_dirty_terminal_count.load(std::memory_order_acquire), 1);
    // The terminal io callback may still hold its BatchDesc pin; a deferred
    // cleanup is a legal outcome here.
    Status free_status = h.engine->freeBatchID(batch_id);
    ASSERT_TRUE(free_status.ok() || free_status.IsBatchCleanupDeferred());
    fake_peer.release();
}

TEST(TcpWriteVisibilityTest, WritePayloadNoProgressFailsWithinBoundedDeadline) {
    constexpr size_t kRequestSize = 64ull << 20;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar status_timeout("MC_TCP_STATUS_TIMEOUT_SEC", "1");
    ScopedEnvVar progress_timeout("MC_TCP_PROGRESS_TIMEOUT_SEC", "1");
    ScopedLaneHooks hooks;
    PayloadStallingWriteServer fake_peer(/*payload_prefix_to_read=*/0);
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(P2PHANDSHAKE, "127.0.0.2:18044", kRequestSize);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto batch_id = h.engine->allocateBatchID(1);
    ASSERT_TRUE(
        h.engine->submitTransfer(batch_id, {makeWriteRequest(h, kRequestSize)})
            .ok());
    ASSERT_TRUE(fake_peer.waitForHeader(std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_busy_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));

    TransferStatusEnum status = TransferStatusEnum::WAITING;
    const bool terminal = waitForTaskTerminal(
        h.engine.get(), batch_id, std::chrono::milliseconds(1500), &status);
    EXPECT_TRUE(terminal)
        << "RED: a connected WRITE that makes no payload progress has no "
           "general progress deadline";
    EXPECT_EQ(status, TransferStatusEnum::FAILED);

    fake_peer.release();
    if (waitForTaskTerminal(h.engine.get(), batch_id,
                            std::chrono::seconds(5))) {
        expectEverySliceCompletedExactlyOnce(batch_id);
        // The terminal io callback may still hold its BatchDesc pin; a
        // deferred cleanup is a legal outcome here.
        Status free_status = h.engine->freeBatchID(batch_id);
        EXPECT_TRUE(free_status.ok() || free_status.IsBatchCleanupDeferred());
    } else {
        h.engine.reset();
        reclaimBatchDescAfterEngineShutdownForTest(batch_id);
    }
}

TEST(TcpWriteVisibilityTest,
     WritePayloadPartialProgressThenStallFailsWithinBoundedDeadline) {
    constexpr size_t kRequestSize = 64ull << 20;
    constexpr size_t kObservedPayloadProgress = 128ull << 10;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar status_timeout("MC_TCP_STATUS_TIMEOUT_SEC", "1");
    ScopedEnvVar progress_timeout("MC_TCP_PROGRESS_TIMEOUT_SEC", "1");
    ScopedLaneHooks hooks;
    PayloadStallingWriteServer fake_peer(kObservedPayloadProgress);
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(P2PHANDSHAKE, "127.0.0.2:18045", kRequestSize);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto batch_id = h.engine->allocateBatchID(1);
    ASSERT_TRUE(
        h.engine->submitTransfer(batch_id, {makeWriteRequest(h, kRequestSize)})
            .ok());
    ASSERT_TRUE(fake_peer.waitForHeader(std::chrono::seconds(5)));
    ASSERT_TRUE(fake_peer.waitForPayloadPrefix(std::chrono::seconds(5)))
        << "the server must observe real payload progress before stalling";
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_busy_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));

    TransferStatusEnum status = TransferStatusEnum::WAITING;
    const bool terminal = waitForTaskTerminal(
        h.engine.get(), batch_id, std::chrono::milliseconds(1500), &status);
    EXPECT_TRUE(terminal)
        << "RED: the status-frame timer is not a payload progress deadline "
           "after real WRITE progress stops";
    EXPECT_EQ(status, TransferStatusEnum::FAILED);

    fake_peer.release();
    if (waitForTaskTerminal(h.engine.get(), batch_id,
                            std::chrono::seconds(5))) {
        expectEverySliceCompletedExactlyOnce(batch_id);
        // The terminal io callback may still hold its BatchDesc pin; a
        // deferred cleanup is a legal outcome here.
        Status free_status = h.engine->freeBatchID(batch_id);
        EXPECT_TRUE(free_status.ok() || free_status.IsBatchCleanupDeferred());
    } else {
        h.engine.reset();
        reclaimBatchDescAfterEngineShutdownForTest(batch_id);
    }
}

TEST(TcpWriteVisibilityTest, ShutdownWithArmedProgressDeadlineCompletesOnce) {
    constexpr size_t kRequestSize = 64ull << 20;
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar progress_timeout("MC_TCP_PROGRESS_TIMEOUT_SEC", "10");
    ScopedLaneHooks hooks;
    PayloadStallingWriteServer fake_peer(/*payload_prefix_to_read=*/0);
    ASSERT_TRUE(fake_peer.ok());

    EngineHandle h;
    h.init(P2PHANDSHAKE, "127.0.0.2:18051", kRequestSize);
    ASSERT_TRUE(h.ok);
    pointTcpSegmentAt(h, fake_peer.port());

    const auto batch_id = h.engine->allocateBatchID(1);
    ASSERT_TRUE(
        h.engine->submitTransfer(batch_id, {makeWriteRequest(h, kRequestSize)})
            .ok());
    ASSERT_TRUE(fake_peer.waitForHeader(std::chrono::seconds(5)));
    ASSERT_TRUE(waitForPredicate(
        [] { return lane_busy_count.load(std::memory_order_acquire) >= 1; },
        std::chrono::seconds(5)));

    auto engine = std::move(h.engine);
    auto destruction =
        std::async(std::launch::async,
                   [engine = std::move(engine)]() mutable { engine.reset(); });
    ASSERT_EQ(destruction.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    destruction.get();

    expectEverySliceCompletedExactlyOnceAfterShutdown(batch_id);
    hooks.reset();
    reclaimBatchDescAfterEngineShutdownForTest(batch_id);
    fake_peer.release();
}

TEST(TcpWriteVisibilityTest, EndpointRefreshRoutesNewWorkToNewTcpEndpoint) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    LocalHttpMetadataServer metadata_server;
    ReusingWriteServer endpoint_a;
    ReusingWriteServer endpoint_b;
    ASSERT_TRUE(metadata_server.ok());
    ASSERT_TRUE(endpoint_a.ok());
    ASSERT_TRUE(endpoint_b.ok());

    const std::string logical_peer = "127.0.0.2:18041";
    EngineHandle target;
    target.init(metadata_server.uri(), logical_peer, 64 * 1024);
    ASSERT_TRUE(target.ok);
    EngineHandle h;
    h.init(metadata_server.uri(), "127.0.0.2:18141", 64 * 1024, logical_peer);
    ASSERT_TRUE(h.ok);
    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, endpoint_a.port()), logical_peer);
    ASSERT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
    ASSERT_TRUE(endpoint_a.waitForRequests(1, std::chrono::seconds(5)));

    const auto refreshed_logical_peer =
        publishAndRefreshTcpEndpoint(h, endpoint_b.port());
    ASSERT_EQ(refreshed_logical_peer, logical_peer);

    EXPECT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(endpoint_b.waitForRequests(1, std::chrono::seconds(5)))
        << "new work did not observe endpoint B after explicit metadata "
           "refresh";
    EXPECT_EQ(endpoint_a.acceptedCount(), 1)
        << "endpoint visibility is a separate observation from old-group "
           "retirement";
}

TEST(TcpWriteVisibilityTest, ReconnectsWhenPeerClosesIdlePooledSocket) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    LocalHttpMetadataServer metadata_server;
    ReusingWriteServer endpoint;
    ASSERT_TRUE(metadata_server.ok());
    ASSERT_TRUE(endpoint.ok());

    const std::string logical_peer = "127.0.0.2:18061";
    EngineHandle target;
    target.init(metadata_server.uri(), logical_peer, 64 * 1024);
    ASSERT_TRUE(target.ok);
    EngineHandle h;
    h.init(metadata_server.uri(), "127.0.0.2:18161", 64 * 1024, logical_peer);
    ASSERT_TRUE(h.ok);
    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, endpoint.port()), logical_peer);
    ASSERT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
    ASSERT_TRUE(endpoint.waitForRequests(1, std::chrono::seconds(5)));
    endpoint.closeClientConnections();
    ASSERT_TRUE(endpoint.waitForNoActiveConnections(std::chrono::seconds(5)));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    EXPECT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
    EXPECT_EQ(endpoint.acceptedCount(), 2);
}

TEST(TcpWriteVisibilityTest,
     ConcurrentEndpointRefreshNeverCombinesHostAndPortSnapshots) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    LocalHttpMetadataServer metadata_server;
    ReusingWriteServer endpoint_a(false, "127.0.0.1");
    ReusingWriteServer endpoint_b(false, "127.0.0.2");
    ASSERT_TRUE(metadata_server.ok());
    ASSERT_TRUE(endpoint_a.ok());
    ASSERT_TRUE(endpoint_b.ok());

    const std::string logical_peer = "127.0.0.2:18051";
    EngineHandle target;
    target.init(metadata_server.uri(), logical_peer, 64 * 1024);
    ASSERT_TRUE(target.ok);
    EngineHandle h;
    h.init(metadata_server.uri(), "127.0.0.2:18151", 64 * 1024, logical_peer);
    ASSERT_TRUE(h.ok);
    ASSERT_TRUE(
        metadata_server.rewriteStoredRpcHost(logical_peer, "127.0.0.1"));
    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, h.segment_id, endpoint_a.port(),
                                           "127.0.0.1"),
              logical_peer);

    // Declare the future first so the hook's destructor releases a blocked
    // submitter before the future is destroyed on any fatal assertion path.
    std::future<TransferStatusEnum> transfer;
    ScopedStartTransferMetadataHook hook;
    transfer = std::async(std::launch::async, [&] {
        return runOne(h.engine.get(), makeWriteRequest(h, 1));
    });
    ASSERT_TRUE(waitForPredicate(
        [] {
            return start_transfer_metadata_hook_entered.load(
                std::memory_order_acquire);
        },
        std::chrono::seconds(5)));

    auto metadata = h.engine->getMetadata();
    auto old_snapshot = metadata->getSegmentDescByID(h.segment_id);
    ASSERT_NE(old_snapshot, nullptr);
    auto authoritative = *old_snapshot;
    authoritative.tcp_data_host = "127.0.0.2";
    authoritative.tcp_data_port = endpoint_b.port();
    ASSERT_TRUE(
        metadata_server.rewriteStoredRpcHost(logical_peer, "127.0.0.2"));
    ASSERT_EQ(metadata->updateSegmentDesc(logical_peer, authoritative), 0);
    ASSERT_EQ(h.engine->syncSegmentCache(logical_peer), 0);

    hook.release();
    ASSERT_EQ(transfer.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(transfer.get(), TransferStatusEnum::COMPLETED)
        << "a transfer that captured endpoint A before refresh must not use "
           "the new host with endpoint A's old port";
    EXPECT_TRUE(endpoint_a.waitForRequests(1, std::chrono::seconds(5)));

    hook.reset();
    EXPECT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(endpoint_b.waitForRequests(1, std::chrono::seconds(5)));
    EXPECT_EQ(endpoint_a.acceptedCount(), 1);
    EXPECT_EQ(endpoint_b.acceptedCount(), 1);
}

TEST(TcpWriteVisibilityTest, EndpointRefreshRetiresOldTcpGroup) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    LocalHttpMetadataServer metadata_server;
    ReusingWriteServer endpoint_a;
    ReusingWriteServer endpoint_b;
    ASSERT_TRUE(metadata_server.ok());
    ASSERT_TRUE(endpoint_a.ok());
    ASSERT_TRUE(endpoint_b.ok());

    const std::string logical_peer = "127.0.0.2:18042";
    EngineHandle target;
    target.init(metadata_server.uri(), logical_peer, 64 * 1024);
    ASSERT_TRUE(target.ok);
    EngineHandle h;
    h.init(metadata_server.uri(), "127.0.0.2:18142", 64 * 1024, logical_peer);
    ASSERT_TRUE(h.ok);
    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, endpoint_a.port()), logical_peer);
    ASSERT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
    ASSERT_TRUE(endpoint_a.waitForRequests(1, std::chrono::seconds(5)));
    ASSERT_EQ(endpoint_a.activeAcceptedCount(), 1);

    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, endpoint_b.port()), logical_peer);
    ASSERT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
    ASSERT_TRUE(endpoint_b.waitForRequests(1, std::chrono::seconds(5)));

    EXPECT_TRUE(
        endpoint_a.waitForNoActiveConnections(std::chrono::milliseconds(500)))
        << "RED: endpoint B is visible, but the idle group/socket for old "
           "endpoint A is never retired";
}

TEST(TcpWriteVisibilityTest, SharedEndpointOnePeerMovesDoesNotRetireOtherPeer) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    LocalHttpMetadataServer metadata_server;
    ReusingWriteServer endpoint_a;
    ReusingWriteServer endpoint_b;
    ASSERT_TRUE(metadata_server.ok());
    ASSERT_TRUE(endpoint_a.ok());
    ASSERT_TRUE(endpoint_b.ok());

    const std::string logical_peer_x = "127.0.0.2:18046";
    const std::string logical_peer_y = "127.0.0.2:18047";
    EngineHandle target_x;
    target_x.init(metadata_server.uri(), logical_peer_x, 64 * 1024);
    ASSERT_TRUE(target_x.ok);
    EngineHandle target_y;
    target_y.init(metadata_server.uri(), logical_peer_y, 64 * 1024);
    ASSERT_TRUE(target_y.ok);
    EngineHandle h;
    h.init(metadata_server.uri(), "127.0.0.2:18146", 64 * 1024, logical_peer_x);
    ASSERT_TRUE(h.ok);
    const auto segment_y = h.engine->openSegment(logical_peer_y);
    ASSERT_NE(h.engine->getMetadata()->getSegmentDescByID(segment_y), nullptr);

    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, h.segment_id, endpoint_a.port()),
              logical_peer_x);
    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, segment_y, endpoint_a.port()),
              logical_peer_y);
    ASSERT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
    auto peer_y_request = makeWriteRequest(h, 1);
    peer_y_request.target_id = segment_y;
    ASSERT_EQ(runOne(h.engine.get(), peer_y_request),
              TransferStatusEnum::COMPLETED);
    ASSERT_TRUE(endpoint_a.waitForRequests(2, std::chrono::seconds(5)));
    ASSERT_EQ(endpoint_a.acceptedCount(), 1);

    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, h.segment_id, endpoint_b.port()),
              logical_peer_x);
    ASSERT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
    ASSERT_TRUE(endpoint_b.waitForRequests(1, std::chrono::seconds(5)));

    EXPECT_EQ(endpoint_a.activeAcceptedCount(), 1)
        << "moving peer X must not retire endpoint A while peer Y still maps "
           "to it";
    ASSERT_EQ(runOne(h.engine.get(), peer_y_request),
              TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(endpoint_a.waitForRequests(3, std::chrono::seconds(5)));
    EXPECT_EQ(endpoint_a.acceptedCount(), 1)
        << "peer Y should retain and reuse the shared endpoint-A group";
}

TEST(TcpWriteVisibilityTest, EndpointChangesAtoBtoCWithoutLeakingOldGroups) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    LocalHttpMetadataServer metadata_server;
    ReusingWriteServer endpoint_a;
    ReusingWriteServer endpoint_b;
    ReusingWriteServer endpoint_c;
    ASSERT_TRUE(metadata_server.ok());
    ASSERT_TRUE(endpoint_a.ok());
    ASSERT_TRUE(endpoint_b.ok());
    ASSERT_TRUE(endpoint_c.ok());

    const std::string logical_peer = "127.0.0.2:18048";
    EngineHandle target;
    target.init(metadata_server.uri(), logical_peer, 64 * 1024);
    ASSERT_TRUE(target.ok);
    EngineHandle h;
    h.init(metadata_server.uri(), "127.0.0.2:18148", 64 * 1024, logical_peer);
    ASSERT_TRUE(h.ok);

    for (const auto* endpoint : {&endpoint_a, &endpoint_b, &endpoint_c}) {
        ASSERT_EQ(publishAndRefreshTcpEndpoint(h, endpoint->port()),
                  logical_peer);
        ASSERT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
                  TransferStatusEnum::COMPLETED);
        ASSERT_TRUE(endpoint->waitForRequests(1, std::chrono::seconds(5)));
    }

    EXPECT_TRUE(endpoint_a.waitForNoActiveConnections(std::chrono::seconds(5)));
    EXPECT_TRUE(endpoint_b.waitForNoActiveConnections(std::chrono::seconds(5)));
    EXPECT_EQ(endpoint_c.activeAcceptedCount(), 1);
    EXPECT_EQ(endpoint_a.acceptedCount(), 1);
    EXPECT_EQ(endpoint_b.acceptedCount(), 1);
    EXPECT_EQ(endpoint_c.acceptedCount(), 1);
}

TEST(TcpWriteVisibilityTest, EndpointRetirementRacesWithBusyCompletion) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    LocalHttpMetadataServer metadata_server;
    ReusingWriteServer endpoint_a(/*hold_first_ack=*/true);
    ReusingWriteServer endpoint_b;
    ASSERT_TRUE(metadata_server.ok());
    ASSERT_TRUE(endpoint_a.ok());
    ASSERT_TRUE(endpoint_b.ok());

    const std::string logical_peer = "127.0.0.2:18049";
    EngineHandle target;
    target.init(metadata_server.uri(), logical_peer, 64 * 1024);
    ASSERT_TRUE(target.ok);
    EngineHandle h;
    h.init(metadata_server.uri(), "127.0.0.2:18149", 64 * 1024, logical_peer);
    ASSERT_TRUE(h.ok);
    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, endpoint_a.port()), logical_peer);

    const auto busy_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(
        h.engine->submitTransfer(busy_batch, {makeWriteRequest(h, 1)}).ok());
    ASSERT_TRUE(endpoint_a.waitForFirstRequest(std::chrono::seconds(5)));

    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, endpoint_b.port()), logical_peer);
    ASSERT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
    EXPECT_EQ(endpoint_a.activeAcceptedCount(), 1)
        << "a retiring group must retain a BUSY session until completion";

    endpoint_a.releaseFirstAck();
    TransferStatusEnum status = TransferStatusEnum::WAITING;
    ASSERT_TRUE(waitForTaskTerminal(h.engine.get(), busy_batch,
                                    std::chrono::seconds(5), &status));
    EXPECT_EQ(status, TransferStatusEnum::COMPLETED);
    expectEverySliceCompletedExactlyOnce(busy_batch);
    EXPECT_TRUE(endpoint_a.waitForNoActiveConnections(std::chrono::seconds(5)));
    EXPECT_TRUE(h.engine->freeBatchID(busy_batch).ok());
}

TEST(TcpWriteVisibilityTest, EndpointRetirementRacesWithShutdown) {
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    LocalHttpMetadataServer metadata_server;
    ReusingWriteServer endpoint_a(/*hold_first_ack=*/true);
    ReusingWriteServer endpoint_b;
    ASSERT_TRUE(metadata_server.ok());
    ASSERT_TRUE(endpoint_a.ok());
    ASSERT_TRUE(endpoint_b.ok());

    const std::string logical_peer = "127.0.0.2:18050";
    EngineHandle target;
    target.init(metadata_server.uri(), logical_peer, 64 * 1024);
    ASSERT_TRUE(target.ok);
    EngineHandle h;
    h.init(metadata_server.uri(), "127.0.0.2:18150", 64 * 1024, logical_peer);
    ASSERT_TRUE(h.ok);
    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, endpoint_a.port()), logical_peer);

    const auto busy_batch = h.engine->allocateBatchID(1);
    ASSERT_TRUE(
        h.engine->submitTransfer(busy_batch, {makeWriteRequest(h, 1)}).ok());
    ASSERT_TRUE(endpoint_a.waitForFirstRequest(std::chrono::seconds(5)));
    ASSERT_EQ(publishAndRefreshTcpEndpoint(h, endpoint_b.port()), logical_peer);
    ASSERT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);

    auto engine = std::move(h.engine);
    auto destruction =
        std::async(std::launch::async,
                   [engine = std::move(engine)]() mutable { engine.reset(); });
    ASSERT_EQ(destruction.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    destruction.get();
    endpoint_a.releaseFirstAck();

    expectEverySliceCompletedExactlyOnceAfterShutdown(busy_batch);
    reclaimBatchDescAfterEngineShutdownForTest(busy_batch);
}

TEST(TcpWriteVisibilityTest, RpcMetadataRefreshInvalidatesCachedHost) {
    LocalHttpMetadataServer metadata_server;
    ASSERT_TRUE(metadata_server.ok());

    const std::string logical_peer = "127.0.0.2:18043";
    EngineHandle target;
    target.init(metadata_server.uri(), logical_peer, 64 * 1024);
    ASSERT_TRUE(target.ok);
    EngineHandle h;
    h.init(metadata_server.uri(), "127.0.0.2:18143", 64 * 1024, logical_peer);
    ASSERT_TRUE(h.ok);
    auto metadata = h.engine->getMetadata();
    auto segment = metadata->getSegmentDescByID(h.segment_id);
    ASSERT_NE(segment, nullptr);
    ASSERT_EQ(segment->name, logical_peer);

    TransferMetadata::RpcMetaDesc initial_rpc;
    ASSERT_EQ(metadata->getRpcMetaEntry(logical_peer, initial_rpc), 0);
    const std::string endpoint_b_host = "198.51.100.29";
    ASSERT_NE(initial_rpc.ip_or_host_name, endpoint_b_host);
    ASSERT_TRUE(
        metadata_server.rewriteStoredRpcHost(logical_peer, endpoint_b_host));

    auto authoritative = *segment;
    // Model a peer that predates tcp_data_host publication. Refresh must
    // resolve the authoritative RPC host once and freeze it into the local
    // SegmentDesc snapshot before startTransfer can consume it.
    authoritative.tcp_data_host.clear();
    authoritative.tcp_data_port =
        segment->tcp_data_port == 65534 ? 65533 : 65534;
    ASSERT_EQ(metadata->updateSegmentDesc(logical_peer, authoritative), 0);
    ASSERT_EQ(h.engine->syncSegmentCache(logical_peer), 0);
    auto refreshed_segment = metadata->getSegmentDescByID(h.segment_id);
    ASSERT_NE(refreshed_segment, nullptr);
    ASSERT_EQ(refreshed_segment->tcp_data_host, endpoint_b_host);
    ASSERT_EQ(refreshed_segment->tcp_data_port, authoritative.tcp_data_port);

    TransferMetadata::RpcMetaDesc refreshed_rpc;
    ASSERT_EQ(metadata->getRpcMetaEntry(logical_peer, refreshed_rpc), 0);
    EXPECT_EQ(refreshed_rpc.ip_or_host_name, endpoint_b_host)
        << "RED: segment metadata refreshed, but getRpcMetaEntry() retained "
           "the independently cached host "
        << initial_rpc.ip_or_host_name;
}

#endif

namespace {
// Forks children that keep a copy of every descriptor the process has open at
// the time of the fork. They exit when this object is destroyed.
class ScopedDescriptorHoldingChildren {
   public:
    ScopedDescriptorHoldingChildren() { ok_ = pipe(pipe_) == 0; }
    ~ScopedDescriptorHoldingChildren() {
        close(pipe_[1]);
        for (pid_t child : children_) (void)waitpid(child, nullptr, 0);
        close(pipe_[0]);
    }
    bool ok() const { return ok_; }

    void forkChild() {
        const pid_t child = fork();
        if (child == 0) {
            // Block until the parent closes the write end of the pipe.
            close(pipe_[1]);
            char byte;
            while (read(pipe_[0], &byte, 1) < 0 && errno == EINTR) {
            }
            _exit(0);
        }
        if (child > 0) children_.push_back(child);
    }

   private:
    int pipe_[2] = {-1, -1};
    bool ok_ = false;
    std::vector<pid_t> children_;
};

// Narrows the engine's port range to `count` consecutive ports and holds each
// of them with a socket that is bound with SO_REUSEADDR and does not listen.
class ScopedBusyPortRange {
   public:
    explicit ScopedBusyPortRange(uint16_t count)
        : saved_min_(globalConfig().rpc_min_port),
          saved_max_(globalConfig().rpc_max_port) {
        // Stay clear of the default range, which other test processes use.
        for (uint16_t first = 20000; first < 30000; first += count) {
            if (!holdAll(first, count)) continue;
            first_ = first;
            globalConfig().rpc_min_port = first;
            globalConfig().rpc_max_port = first + count - 1;
            return;
        }
    }
    ~ScopedBusyPortRange() {
        closeAll();
        globalConfig().rpc_min_port = saved_min_;
        globalConfig().rpc_max_port = saved_max_;
    }
    bool ok() const { return !fds_.empty(); }

    // Frees one port of the range and returns it.
    uint16_t release(size_t index) {
        close(fds_[index]);
        fds_[index] = -1;
        return first_ + index;
    }

    // Moves every port to an IPv6-only socket, which leaves 0.0.0.0:port
    // free. Returns false on a host without IPv6.
    bool holdOverIPv6Only() {
        for (size_t i = 0; i < fds_.size(); ++i) {
            sockaddr_in6 addr{};
            addr.sin6_family = AF_INET6;
            addr.sin6_port = htons(first_ + i);
            const int one = 1;
            const int fd = socket(AF_INET6, SOCK_STREAM, 0);
            if (fd < 0) return false;
            close(fds_[i]);
            fds_[i] = fd;
            if (setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &one, sizeof(one)) ||
                bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
                return false;
        }
        return true;
    }

   private:
    bool holdAll(uint16_t first, uint16_t count) {
        for (uint16_t i = 0; i < count; ++i) {
            // A bind with SO_REUSEADDR also succeeds on a port that the
            // engine cannot bind, so check the port without the option first.
            const int probe = bindPort(first + i, false);
            if (probe >= 0) close(probe);
            const int fd = probe >= 0 ? bindPort(first + i, true) : -1;
            if (fd < 0) {
                closeAll();
                return false;
            }
            fds_.push_back(fd);
        }
        return true;
    }

    static int bindPort(uint16_t port, bool reuse_address) {
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(port);
        const int one = reuse_address ? 1 : 0;
        const int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd >= 0 &&
            setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) == 0 &&
            bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0)
            return fd;
        if (fd >= 0) close(fd);
        return -1;
    }

    void closeAll() {
        for (int fd : fds_)
            if (fd >= 0) close(fd);
        fds_.clear();
    }

    const uint16_t saved_min_;
    const uint16_t saved_max_;
    uint16_t first_ = 0;
    std::vector<int> fds_;
};
}  // namespace

TEST(TcpWriteVisibilityTest, InstallSurvivesForkWhilePublishingSegment) {
    // install() publishes the segment with a PUT. A child forked during that
    // PUT keeps every descriptor the engine has open at that point, including
    // any socket that holds the data port.
    ScopedDescriptorHoldingChildren children;
    ASSERT_TRUE(children.ok());
    LocalHttpMetadataServer metadata_server([&] { children.forkChild(); });
    ASSERT_TRUE(metadata_server.ok());

    EngineHandle h;
    h.init(metadata_server.uri(), "127.0.0.2:18062", 64 * 1024);
    ASSERT_TRUE(h.ok);
    EXPECT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
}

TEST(TcpWriteVisibilityTest, InstallListensOnAFreePortAmongBusyOnes) {
    ScopedBusyPortRange range(32);
    ASSERT_TRUE(range.ok());
    // One port for the RPC listener and one for the data listener.
    const std::set<uint16_t> free_ports = {range.release(5), range.release(20)};

    EngineHandle h;
    h.init(P2PHANDSHAKE, "127.0.0.1:0", 64 * 1024);
    ASSERT_TRUE(h.ok);
    auto desc = h.engine->getMetadata()->getSegmentDescByID(h.segment_id);
    ASSERT_NE(desc, nullptr);
    EXPECT_EQ(free_ports.count(desc->tcp_data_port), 1u);
    EXPECT_EQ(runOne(h.engine.get(), makeWriteRequest(h, 1)),
              TransferStatusEnum::COMPLETED);
}

TEST(TcpWriteVisibilityTest, InstallFailsWhenEveryPortInRangeIsBusy) {
    auto engine = std::make_unique<TransferEngine>(false);
    ASSERT_EQ(engine->init(P2PHANDSHAKE, "127.0.0.1:0", "127.0.0.1", 0), 0);
    ScopedBusyPortRange range(4);
    ASSERT_TRUE(range.ok());
    EXPECT_EQ(engine->installTransport("tcp", nullptr), nullptr);
}

TEST(TcpWriteVisibilityTest, InstallFailsWhenEveryPortIsBusyOverIPv6) {
    auto engine = std::make_unique<TransferEngine>(false);
    ASSERT_EQ(engine->init(P2PHANDSHAKE, "127.0.0.1:0", "127.0.0.1", 0), 0);
    ScopedBusyPortRange range(4);
    ASSERT_TRUE(range.ok());
    if (!range.holdOverIPv6Only()) GTEST_SKIP() << "cannot bind IPv6 sockets";
    EXPECT_EQ(engine->installTransport("tcp", nullptr), nullptr);
}
