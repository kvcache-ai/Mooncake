// Copyright 2025 KVCache.AI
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

#pragma once

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "tent/common/status.h"
#include "tent/common/types.h"
#include "tent/metrics/cached_metric.h"
#include "tent/metrics/config_loader.h"

// Compile-time metrics enable/disable switch
// Can be set via CMake option TENT_METRICS_ENABLED or define
// TENT_METRICS_ENABLED=0/1 Default is OFF (0) to match CMake default:
// option(TENT_METRICS_ENABLED ... OFF)
#ifndef TENT_METRICS_ENABLED
#define TENT_METRICS_ENABLED 0
#endif

#if TENT_METRICS_ENABLED
#include <csignal>  // Required before ylt headers: coro_io.hpp uses std::signal/SIGPIPE
#include <ylt/metric.hpp>
#include <ylt/coro_http/coro_http_server.hpp>
#endif

namespace mooncake::tent {

// Estimated buffer size for Prometheus metrics serialization (pre-allocation
// optimization)
constexpr size_t kPrometheusBufferSize = 4096;

/**
 * @brief TENT metrics system with HTTP server for Prometheus scraping
 *
 * This class provides:
 * - Metrics collection using yalantinglibs
 * - HTTP server for /metrics endpoint (Prometheus format)
 * - Optional periodic logging of metrics summary
 * - Compile-time disable option (TENT_METRICS_ENABLED=0) for zero overhead
 * - Runtime disable option via setEnabled(false) for minimal overhead
 *
 * Hot-path counters and histograms record through pre-resolved label cells
 * (see cached_metric.h): TransportType and Request::OpCode label domains are
 * small fixed enums, so each label's atomic cell is resolved once and cached,
 * turning the steady-state update into relaxed atomic adds with no locks.
 */
class TentMetrics {
   public:
    static TentMetrics& instance();

    // Build-time capability query for embedders and diagnostics. A build with
    // metrics compiled out has no HTTP endpoint, so this must remain available
    // in both the enabled implementation and the no-op stub.
    static constexpr bool isCompiledIn() noexcept {
        return TENT_METRICS_ENABLED != 0;
    }

    // Initialize with configuration and start HTTP server
    Status initialize(const MetricsConfig& config);

    // Cleanup and stop HTTP server
    void shutdown();

    // Runtime enable/disable switch
    // When disabled, record* functions return immediately with minimal overhead
    static void setEnabled(bool enabled) {
        runtime_enabled_.store(enabled, std::memory_order_relaxed);
    }
    static bool isEnabled() {
        return runtime_enabled_.load(std::memory_order_relaxed);
    }

    // Record logical transfer outcomes. The TransportType argument is the
    // terminal transport: after failover, a recovered request is attributed to
    // the transport that completed it.
    void recordReadCompleted(TransportType tp, size_t bytes,
                             double latency_seconds = 0.0);
    void recordWriteCompleted(TransportType tp, size_t bytes,
                              double latency_seconds = 0.0);
    void recordReadFailed(TransportType tp);
    void recordWriteFailed(TransportType tp);

    // Lossless logical-request accounting. A successful start returns true
    // and must be paired with exactly one finish, even if runtime recording is
    // disabled while the request is in flight. These methods only touch cells
    // pre-resolved during initialize(), so the transfer path never allocates
    // or takes a metrics lock.
    bool recordLogicalRequestStarted(Request::OpCode operation) noexcept;
    void recordLogicalRequestFinished(Request::OpCode operation,
                                      TransferStatusEnum status) noexcept;
    // Failover counter is labeled with both the source and destination
    // transport types so failover flows (e.g. rdma->tcp) are queryable.
    void recordTransportFailover(TransportType from, TransportType to);

    // Record physical transport attempts separately from logical requests.
    // "Started" means the engine is about to call submitTransferTasks (or the
    // staging equivalent). "Finished" records exactly one bounded terminal
    // outcome and the observed attempt duration. FAILED outcomes (including
    // synchronous submit failures) also increment the compatibility
    // attempt-failure counter.
    bool recordTransportAttemptStarted(TransportType tp,
                                       Request::OpCode operation) noexcept;
    void recordTransportAttemptFinished(TransportType tp,
                                        Request::OpCode operation,
                                        TransferStatusEnum status,
                                        double latency_us) noexcept;

    // Record the deadline feasibility ratio (MLU) for a completed transfer
    // that carried a deadline. mlu = actual_transfer_seconds / window_seconds,
    // where window_seconds is (deadline - submit_time). mlu < 1 means the
    // transfer met its deadline; mlu >= 1 means it missed. Observability only.
    void recordDeadlineMLU(TransportType tp, double mlu);

    // Record a transfer whose deadline was already in the past at submit time
    // (infeasible window). Recorded into a dedicated counter so it is
    // distinguishable from genuine MLU samples in the histogram above.
    void recordDeadlineInfeasible(TransportType tp);

    // Record a batch abandoned by lazyFreeBatch after repeated failed reclaim
    // attempts. Such a batch stays on the freelist without further retries and
    // is only reclaimed at engine teardown, so a nonzero value means resources
    // are parked until shutdown and the last reclaim error is in the log.
    void recordBatchQuarantined();

    // Why a task failed. "submit" failures were observed synchronously at
    // submission (the transport rejected the request); "poll" failures were
    // observed by polling after the request had been accepted; timeout and
    // canceled come from the terminal status itself.
    enum class TaskFailureReason { Submit, Poll, Timeout, Canceled };

    // Record a task-level failure with its reason. Additive to the legacy
    // read/write_failures_total counters (which stay label-compatible); also
    // the only failure metric that records TIMEOUT/CANCELED outcomes.
    void recordTaskFailure(TransportType tp, TaskFailureReason reason);

    enum class StreamEvent {
        Queued,
        AttemptStarted,
        AttemptSuccess,
        ConnectStarted,
        ConnectSuccess,
        ConnectionError,
        IoError,
        Timeout,
        PeerClosed,
        Canceled,
        RemoteError,
        RetryIssued,
        RetryExhausted,
    };
    enum class StreamOutcome {
        Success,
        ConnectionError,
        IoError,
        Timeout,
        PeerClosed,
        Canceled,
        RemoteError,
    };

    // Stream metrics cover TCP and HP-TCP. A queued event belongs to a
    // logical task for TCP and a physical slice operation for HP-TCP; attempt
    // events and latency always describe a physical network attempt.
    void recordStreamEvent(TransportType transport, Request::OpCode operation,
                           StreamEvent event, int64_t count = 1);
    void recordStreamAttempt(TransportType transport, Request::OpCode operation,
                             StreamOutcome outcome, double latency_us);
    void recordStreamQueueWait(TransportType transport,
                               Request::OpCode operation, double latency_us);
    enum class StreamConnectionRole { Client, Server };
    enum class ProtocolErrorKind {
        InvalidSize,
        BadMagic,
        BadVersion,
        InvalidReserved,
        BadOpcode,
        BadLength,
        InvalidStatus,
        RequestIdMismatch,
        CommittedLengthMismatch,
    };
    // Paired stream state gauges. These updates remain active when runtime
    // sampling is disabled so current state cannot drift.
    void recordStreamQueueDepth(TransportType transport, int64_t delta);
    void recordStreamBusyWorkers(TransportType transport, int64_t delta);
    void recordStreamAdmission(TransportType transport, int64_t task_delta,
                               int64_t byte_delta);
    void recordStreamConnection(TransportType transport,
                                StreamConnectionRole role, int64_t delta);
    void recordProtocolError(TransportType transport, ProtocolErrorKind kind);
    void recordTcpSocketSample(TransportType transport,
                               StreamConnectionRole role,
                               uint32_t retransmit_delta, uint32_t rtt_us,
                               uint32_t congestion_window_segments);

    // In-flight transport attempts (gauge): incremented when an attempt is
    // submitted, decremented when it finishes. Reflects how much work is
    // sitting in the engine right now — a persistently high or stuck value
    // is the signature of a stalled pipeline. Gauge updates are paired
    // add/sub operations, so they execute whenever initialized and ignore
    // setEnabled(): skipping one half of a pair across an enable/disable
    // transition would permanently corrupt the gauge.
    void recordInflightAttemptStarted(TransportType tp);
    void recordInflightAttemptFinished(TransportType tp);

    // Registered buffer bytes per transport (gauge), maintained on
    // register/unregisterLocalMemory. Same pairing rule as above.
    void recordRegisteredBufferBytes(TransportType tp, int64_t delta);

    enum class MnnvlEvent {
        FabricFallback,
        StrictFailure,
        PoolHit,
        PoolMiss,
        CompletionQuery
    };
    void recordMnnvlEvent(MnnvlEvent event);

    enum class Stage {
        QueueWait,
        Dispatch,
        Transport,
    };

    // Causal chain: record per-stage latency breakdown (microseconds).
    void recordStageLatency(Stage stage, TransportType tp, double latency_us);

    // Get metrics for HTTP server
    std::string getPrometheusMetrics();
    std::string getJsonMetrics();
    std::string getSummaryString();

    // Check if initialized
    bool isInitialized() const { return initialized_; }

    // Port the HTTP metrics server is bound to, or 0 when the endpoint is not
    // running (log-only mode, or metrics disabled at compile time). Backed by
    // an atomic so it is safe to read from other threads while initialize() is
    // still running.
    uint16_t httpPort() const {
        return bound_http_port_.load(std::memory_order_relaxed);
    }

   private:
    TentMetrics() = default;
    ~TentMetrics();
    TentMetrics(const TentMetrics&) = delete;
    TentMetrics& operator=(const TentMetrics&) = delete;

    // Runtime enable flag (atomic for thread-safe access with minimal overhead)
    static inline std::atomic<bool> runtime_enabled_{true};

    // Serializes process-wide initialize/shutdown and protects config_.
    std::mutex lifecycle_mutex_;

    std::atomic<bool> initialized_{false};
    MetricsConfig config_;
    // Port the HTTP server actually bound to, 0 until a successful bind. Kept
    // separate from config_.http_port and atomic because httpPort() may be read
    // by other threads while the initializing thread is still binding a port.
    std::atomic<uint16_t> bound_http_port_{0};

#if TENT_METRICS_ENABLED
    friend class TentMetricsTestPeer;

    // Published only after every bounded accounting label has a resolved
    // cell and the metrics subsystem is fully initialized. Starts use this
    // separate barrier so shutdown can reject new pairs while allowing already
    // started pairs to finish before initialized_ is cleared.
    std::atomic<bool> accounting_ready_{false};

    static constexpr size_t kSerializationFormatCount = 2;
    static constexpr size_t kPrometheusFormat = 0;
    static constexpr size_t kJsonFormat = 1;

    // Metrics about the metrics pipeline itself. They deliberately live in
    // plain atomics instead of the ylt registry so they are always emitted,
    // including while runtime recording is disabled or before any transfer
    // metric has received a sample.
    std::atomic<uint64_t> http_start_failures_{0};
    std::array<std::atomic<uint64_t>, kSerializationFormatCount>
        serialization_attempts_{{0, 0}};
    std::array<std::atomic<uint64_t>, kSerializationFormatCount>
        serialization_failures_{{0, 0}};
    std::array<std::atomic<uint64_t>, kSerializationFormatCount>
        last_serialization_success_timestamp_seconds_{{0, 0}};

    // Initialize and start the HTTP server on the configured port. Port
    // assignment is deterministic: co-located ranks are expected to be given
    // distinct ports explicitly (e.g. base_port + local_rank) rather than
    // auto-scanned. Returns an error if the port cannot be bound (the caller
    // then degrades to log-only metrics); on success bound_http_port_ is set.
    Status initHttpServer();

    // Register the /metrics, /metrics/summary, /metrics/json and /health
    // endpoints on the current http_server_ instance.
    void registerHttpHandlers();

    // Build an endpoint response and report whether serialization succeeded.
    // The public string-returning methods retain their existing API, while the
    // HTTP handlers use the boolean result to return 5xx on failure.
    bool tryGetPrometheusMetrics(std::string& result);
    bool tryGetJsonMetrics(std::string& result);

    // Apply common attempt/failure/last-success accounting around both output
    // formats. Kept off the transfer hot path; this runs only on scrape or
    // direct serialization requests.
    bool serializeWithAccounting(
        size_t format, std::string& result,
        const std::function<void(std::string&, uint64_t)>& serializer);

    // HTTP server for metrics endpoint
    std::unique_ptr<coro_http::coro_http_server> http_server_;

    // Periodic metric reporting thread
    std::thread metric_report_thread_;
    std::atomic<bool> metric_report_running_{false};
    std::mutex metric_report_mutex_;
    std::condition_variable metric_report_cv_;

    // Counters — stored as base pointers (metric_t*) so that counters with
    // different label arities (N=1 for per-transport, N=2 for failover and
    // transport-attempt operation labels) share one vector for Prometheus
    // serialize(). The concrete typed members below are used directly for
    // JSON/summary aggregation (which need to iterate label values via copy()).
    std::vector<ylt::metric::metric_t*> counters_;

    // Label name arrays for dynamic metric construction.
    static inline const std::array<std::string, 1> kTransportLabel{"transport"};
    static inline const std::array<std::string, 2> kFailoverLabels{"from",
                                                                   "to"};
    static inline const std::array<std::string, 2> kAttemptLabels{"transport",
                                                                  "operation"};
    static inline const std::array<std::string, 1> kOperationLabel{"operation"};
    static inline const std::array<std::string, 2> kLogicalOutcomeLabels{
        "operation", "outcome"};
    static inline const std::array<std::string, 3> kAttemptOutcomeLabels{
        "transport", "operation", "outcome"};
    static inline const std::array<std::string, 2> kTaskFailureLabels{
        "transport", "reason"};
    static inline const std::array<std::string, 3> kStreamEventLabels{
        "transport", "operation", "event"};
    static inline const std::array<std::string, 3> kStreamAttemptLabels{
        "transport", "operation", "outcome"};
    static inline const std::array<std::string, 2> kStreamConnectionLabels{
        "transport", "role"};
    static inline const std::array<std::string, 2> kProtocolErrorLabels{
        "transport", "kind"};

    // Hot-path metrics record through pre-resolved label cells (see
    // cached_metric.h). Label domain sizes: TransportType has
    // kNumTransportTypes values; attempt metrics are additionally labeled by
    // the 2-valued Request::OpCode.
    static constexpr size_t kTransportDomain =
        static_cast<size_t>(kNumTransportTypes);
    static constexpr size_t kOperationDomain = 2;
    static constexpr size_t kAttemptDomain = kTransportDomain * 2;
    static constexpr size_t kOutcomeValueDomain = 4;
    static constexpr size_t kLogicalOutcomeDomain =
        kOperationDomain * kOutcomeValueDomain;
    static constexpr size_t kAttemptOutcomeDomain =
        kAttemptDomain * kOutcomeValueDomain;
    static constexpr size_t kTaskFailureDomain = kTransportDomain * 4;
    static constexpr size_t kStreamEventValueDomain = 13;
    static constexpr size_t kStreamOutcomeDomain = 7;
    static constexpr size_t kStreamOperationDomain = kTransportDomain * 2;
    static constexpr size_t kStreamEventDomain =
        kStreamOperationDomain * kStreamEventValueDomain;
    static constexpr size_t kStreamAttemptDomain =
        kStreamOperationDomain * kStreamOutcomeDomain;
    static constexpr size_t kStreamConnectionDomain = kTransportDomain * 2;
    static constexpr size_t kProtocolErrorKindDomain = 9;
    static constexpr size_t kProtocolErrorDomain =
        kTransportDomain * kProtocolErrorKindDomain;

    // Stable slot indices into the cached-cell label domain.
    static size_t transportSlot(TransportType tp) {
        return static_cast<size_t>(tp);
    }
    static size_t attemptSlot(TransportType tp, Request::OpCode op) {
        return static_cast<size_t>(tp) * 2 + (op == Request::READ ? 0u : 1u);
    }
    static size_t operationSlot(Request::OpCode operation) {
        return operation == Request::READ ? 0u : 1u;
    }
    static size_t outcomeIndex(TransferStatusEnum status) noexcept;
    static size_t logicalOutcomeSlot(Request::OpCode operation,
                                     TransferStatusEnum status) noexcept {
        return operationSlot(operation) * kOutcomeValueDomain +
               outcomeIndex(status);
    }
    static size_t attemptOutcomeSlot(TransportType tp,
                                     Request::OpCode operation,
                                     TransferStatusEnum status) noexcept {
        return attemptSlot(tp, operation) * kOutcomeValueDomain +
               outcomeIndex(status);
    }
    static size_t taskFailureSlot(TransportType tp, TaskFailureReason reason) {
        return static_cast<size_t>(tp) * 4 + static_cast<size_t>(reason);
    }
    static size_t streamOperationSlot(TransportType transport,
                                      Request::OpCode operation) {
        return attemptSlot(transport, operation);
    }
    static size_t streamEventSlot(TransportType transport,
                                  Request::OpCode operation,
                                  StreamEvent event) {
        return streamOperationSlot(transport, operation) *
                   kStreamEventValueDomain +
               static_cast<size_t>(event);
    }
    static size_t streamAttemptSlot(TransportType transport,
                                    Request::OpCode operation,
                                    StreamOutcome outcome) {
        return streamOperationSlot(transport, operation) *
                   kStreamOutcomeDomain +
               static_cast<size_t>(outcome);
    }
    static size_t streamConnectionSlot(TransportType transport,
                                       StreamConnectionRole role) {
        return transportSlot(transport) * 2 + static_cast<size_t>(role);
    }
    static size_t protocolErrorSlot(TransportType transport,
                                    ProtocolErrorKind kind) {
        return transportSlot(transport) * kProtocolErrorKindDomain +
               static_cast<size_t>(kind);
    }

    metrics::CachedDynamicCounter<1> mnnvl_events_total_{
        "tent_mnnvl_events_total", "MNNVL fabric and completion event activity",
        std::array<std::string, 1>{"event"}, 5};

    // Per-transport counters (label: transport). Values are int64_t.
    metrics::CachedDynamicCounter<1> read_bytes_total_{
        "tent_read_bytes_total", "Total bytes read via TENT", kTransportLabel,
        kTransportDomain};
    metrics::CachedDynamicCounter<1> write_bytes_total_{
        "tent_write_bytes_total", "Total bytes written via TENT",
        kTransportLabel, kTransportDomain};
    metrics::CachedDynamicCounter<1> read_requests_total_{
        "tent_read_requests_total", "Total read requests via TENT",
        kTransportLabel, kTransportDomain};
    metrics::CachedDynamicCounter<1> write_requests_total_{
        "tent_write_requests_total", "Total write requests via TENT",
        kTransportLabel, kTransportDomain};
    metrics::CachedDynamicCounter<1> read_failures_total_{
        "tent_read_failures_total", "Total read failures via TENT",
        kTransportLabel, kTransportDomain};
    metrics::CachedDynamicCounter<1> write_failures_total_{
        "tent_write_failures_total", "Total write failures via TENT",
        kTransportLabel, kTransportDomain};
    // Failover is a rare event and its label domain is the cross product of
    // transports, so it stays on the plain locked path.
    ylt::metric::basic_dynamic_counter<int64_t, 2> failover_total_{
        "tent_transport_failover_total",
        "Total cross-transport failover events", kFailoverLabels};
    metrics::CachedDynamicCounter<2> transport_attempts_total_{
        "tent_transport_attempts_total",
        "Total physical transport attempts submitted for execution",
        kAttemptLabels, kAttemptDomain};
    metrics::CachedDynamicCounter<2> transport_attempt_failures_total_{
        "tent_transport_attempt_failures_total",
        "Physical transport attempts that terminated with FAILED",
        kAttemptLabels, kAttemptDomain};
    metrics::CachedDynamicCounter<1> logical_requests_started_total_{
        "tent_logical_requests_started_total",
        "Accepted logical requests by operation", kOperationLabel,
        kOperationDomain};
    metrics::CachedDynamicCounter<2> logical_request_outcomes_total_{
        "tent_logical_request_outcomes_total",
        "Terminal logical request outcomes", kLogicalOutcomeLabels,
        kLogicalOutcomeDomain};
    metrics::CachedDynamicCounter<3> transport_attempt_outcomes_total_{
        "tent_transport_attempt_outcomes_total",
        "Terminal physical transport attempt outcomes", kAttemptOutcomeLabels,
        kAttemptOutcomeDomain};
    // Task-level failures with a reason label, so Grafana can alert on the
    // failure signature (submit vs poll vs timeout vs canceled) without log
    // scraping. Additive to the legacy read/write_failures_total counters.
    metrics::CachedDynamicCounter<2> task_failures_total_{
        "tent_task_failures_total",
        "Task-level failures by terminal transport and failure reason",
        kTaskFailureLabels, kTaskFailureDomain};
    metrics::CachedDynamicCounter<1> deadline_infeasible_total_{
        "tent_deadline_infeasible_total",
        "Transfers whose deadline was already in the past at submit",
        kTransportLabel, kTransportDomain};
    // Label-less: quarantine is a batch-lifecycle event, not a per-transport
    // one (a batch may hold SubBatches on several transports).
    ylt::metric::counter_t quarantined_batches_total_{
        "tent_quarantined_batches_total",
        "Batches abandoned by lazyFreeBatch after repeated failed reclaim "
        "attempts; reclaimed only at engine teardown"};
    metrics::CachedDynamicCounter<3> stream_events_total_{
        "tent_stream_events_total",
        "TCP and HP-TCP queue, attempt, connection, retry and terminal events",
        kStreamEventLabels, kStreamEventDomain};
    metrics::CachedDynamicCounter<2> protocol_errors_total_{
        "tent_protocol_errors_total",
        "Rejected or inconsistent transport protocol frames",
        kProtocolErrorLabels, kProtocolErrorDomain};
    metrics::CachedDynamicCounter<2> tcp_retransmissions_total_{
        "tent_tcp_retransmissions_total",
        "Kernel TCP retransmissions observed through TCP_INFO deltas",
        kStreamConnectionLabels, kStreamConnectionDomain};

    // Gauges, backed by cached cells and updated with add/sub. Serialized as
    // Prometheus gauges (current value per label), NOT via the counters_
    // vector.
    metrics::CachedDynamicCounter<1> inflight_attempts_{
        "tent_inflight_attempts",
        "In-flight transport attempts (submitted, not yet finished)",
        kTransportLabel, kTransportDomain};
    metrics::CachedDynamicCounter<1> logical_requests_inflight_{
        "tent_logical_requests_inflight",
        "Accepted logical requests without a terminal outcome", kOperationLabel,
        kOperationDomain};
    metrics::CachedDynamicCounter<1> stream_queue_depth_{
        "tent_stream_queue_depth", "Queued stream transport operations",
        kTransportLabel, kTransportDomain};
    metrics::CachedDynamicCounter<1> stream_busy_workers_{
        "tent_stream_busy_workers", "Stream workers executing operations",
        kTransportLabel, kTransportDomain};
    metrics::CachedDynamicCounter<1> stream_admitted_tasks_{
        "tent_stream_admitted_tasks",
        "HP-TCP tasks holding bounded admission capacity", kTransportLabel,
        kTransportDomain};
    metrics::CachedDynamicCounter<1> stream_admitted_bytes_{
        "tent_stream_admitted_bytes",
        "HP-TCP bytes holding bounded admission capacity", kTransportLabel,
        kTransportDomain};
    metrics::CachedDynamicCounter<2> stream_connections_{
        "tent_stream_connections", "Open stream connections by endpoint role",
        kStreamConnectionLabels, kStreamConnectionDomain};
    metrics::CachedDynamicCounter<1> registered_buffer_bytes_{
        "tent_registered_buffer_bytes", "Registered local buffer bytes",
        kTransportLabel, kTransportDomain};
    std::vector<metrics::CachedDynamicCounter<1>*> gauges_;

    // Latency histograms use microseconds (us) as unit
    // Default buckets: 100us, 500us, 1ms, 5ms, 10ms, 50ms, 100ms, 500ms, 1s
    static inline const std::vector<double> kLatencyBuckets{
        100, 500, 1000, 5000, 10000, 50000, 100000, 500000, 1000000};
    // Size histograms for request size distribution (in bytes)
    // Default buckets: 1KB, 4KB, 16KB, 64KB, 256KB, 1MB, 4MB, 16MB, 64MB,
    // 256MB, 1GB
    static inline const std::vector<double> kSizeBuckets{
        1024,    4096,     16384,    65536,     262144,    1048576,
        4194304, 16777216, 67108864, 268435456, 1073741824};
    // Deadline feasibility ratio (MLU) distribution for transfers that carried
    // a deadline. Stored in per-mille (MLU x 1000) so the histogram can use
    // integer observe() like the others; the 1000 boundary is MLU == 1.0, the
    // feasible/infeasible line (< 1000 met the deadline, >= 1000 missed it).
    static inline const std::vector<double> kMluPerMilleBuckets{
        100, 250, 500, 750, 900, 1000, 1250, 1500, 2000, 5000};
    // Causal chain stage latency histograms (microseconds)
    // Buckets span 10us to 500ms to capture both fast RDMA and slower TCP.
    static inline const std::vector<double> kStageBuckets{
        10, 50, 100, 500, 1000, 5000, 10000, 50000, 100000, 500000};
    static inline const std::vector<double> kCongestionWindowBuckets{
        1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 4096};

    // Histograms are composed of cached-cell counters: one counter per bucket
    // plus a sum counter. The sum is part of the histogram itself, so no
    // parallel standalone sum counter is needed.
    metrics::CachedDynamicHistogram<1> read_latency_{
        "tent_read_latency_us", "Read latency distribution in microseconds",
        kLatencyBuckets, kTransportLabel, kTransportDomain};
    metrics::CachedDynamicHistogram<1> write_latency_{
        "tent_write_latency_us", "Write latency distribution in microseconds",
        kLatencyBuckets, kTransportLabel, kTransportDomain};
    metrics::CachedDynamicHistogram<1> read_size_{
        "tent_read_size_bytes", "Read request size distribution in bytes",
        kSizeBuckets, kTransportLabel, kTransportDomain};
    metrics::CachedDynamicHistogram<1> write_size_{
        "tent_write_size_bytes", "Write request size distribution in bytes",
        kSizeBuckets, kTransportLabel, kTransportDomain};
    metrics::CachedDynamicHistogram<1> deadline_mlu_{
        "tent_deadline_mlu_permille",
        "Deadline feasibility ratio (MLU x 1000) distribution",
        kMluPerMilleBuckets, kTransportLabel, kTransportDomain};
    metrics::CachedDynamicHistogram<1> stage_queue_wait_{
        "tent_stage_queue_wait_us",
        "Causal chain: queue wait latency in microseconds", kStageBuckets,
        kTransportLabel, kTransportDomain};
    metrics::CachedDynamicHistogram<1> stage_dispatch_{
        "tent_stage_dispatch_us",
        "Causal chain: dispatch latency in microseconds", kStageBuckets,
        kTransportLabel, kTransportDomain};
    metrics::CachedDynamicHistogram<1> stage_transport_{
        "tent_stage_transport_us",
        "Causal chain: transport execution latency in microseconds",
        kStageBuckets, kTransportLabel, kTransportDomain};
    metrics::CachedDynamicHistogram<2> transport_attempt_latency_{
        "tent_transport_attempt_latency_us",
        "Observed physical transport attempt latency in microseconds",
        kLatencyBuckets, kAttemptLabels, kAttemptDomain};
    metrics::CachedDynamicHistogram<3> stream_attempt_latency_{
        "tent_stream_attempt_latency_us",
        "Physical TCP and HP-TCP attempt latency in microseconds",
        kLatencyBuckets, kStreamAttemptLabels, kStreamAttemptDomain};
    metrics::CachedDynamicHistogram<2> tcp_rtt_us_{
        "tent_tcp_rtt_us", "Kernel smoothed TCP RTT samples in microseconds",
        kLatencyBuckets, kStreamConnectionLabels, kStreamConnectionDomain};
    metrics::CachedDynamicHistogram<2> tcp_congestion_window_segments_{
        "tent_tcp_congestion_window_segments",
        "Kernel TCP send congestion window samples in segments",
        kCongestionWindowBuckets, kStreamConnectionLabels,
        kStreamConnectionDomain};
    metrics::CachedDynamicHistogram<2> stream_queue_wait_{
        "tent_stream_queue_wait_us",
        "TCP logical-task and HP-TCP physical-slice queue wait in microseconds",
        kLatencyBuckets, kAttemptLabels, kStreamOperationDomain};

    // Per-transport (N=1) histograms for unified serialization; the N=2
    // transport_attempt_latency_ histogram is serialized separately (see
    // getPrometheusMetrics / getJsonMetrics) via the same templated helpers.
    std::vector<metrics::CachedDynamicHistogram<1>*> histograms_;

    // Serialize a gauge backed by a cached-cell counter: emits the current
    // value per label with # TYPE ... gauge.
    template <uint8_t N>
    void serializeGaugePrometheus(metrics::CachedDynamicCounter<N>& gauge,
                                  std::string& out) const;

    // Append the fixed single-series metrics-pipeline state plus the
    // two-valued serialization format series. `prometheus_success_timestamp`
    // is the timestamp for the scrape currently being built, so the response
    // reports its own successful serialization rather than lagging one scrape.
    void appendSelfMetricsPrometheus(
        std::string& out, uint64_t prometheus_success_timestamp) const;

    // Helper to register all metrics to the vectors
    void registerMetrics();

    // Resolve the complete bounded label domain before any request can record
    // accounting. The hot path then consists only of atomic pointer loads and
    // relaxed additions; a missing cell drops the sample.
    void preResolveAccountingMetrics();

    // Serialize a single histogram in Prometheus text format. Walks the same
    // bucket-counter / sum-counter data the JSON path uses, so the two
    // endpoints can never drift.
    //
    // Templated over label arity N so both the per-transport (N=1) histograms
    // and the transport-attempt (N=2) histogram share one implementation.
    template <uint8_t N>
    void serializeHistogramPrometheus(metrics::CachedDynamicHistogram<N>& hist,
                                      std::string& out) const;
#endif  // TENT_METRICS_ENABLED
};

#if TENT_METRICS_ENABLED

/**
 * @brief RAII helper for automatic latency measurement
 *
 * When runtime metrics are disabled (TentMetrics::isEnabled() == false),
 * this class skips time recording to minimize overhead.
 */
class ScopedLatencyRecorder {
   public:
    enum class OperationType { Read, Write };

    ScopedLatencyRecorder(OperationType type, TransportType tp, size_t bytes)
        : type_(type),
          tp_(tp),
          bytes_(bytes),
          enabled_(TentMetrics::isEnabled()) {
        if (enabled_) {
            start_ = std::chrono::steady_clock::now();
        }
    }

    ~ScopedLatencyRecorder() {
        if (!enabled_ || failed_) return;
        auto end = std::chrono::steady_clock::now();
        double latency = std::chrono::duration<double>(end - start_).count();
        if (type_ == OperationType::Read) {
            TentMetrics::instance().recordReadCompleted(tp_, bytes_, latency);
        } else {
            TentMetrics::instance().recordWriteCompleted(tp_, bytes_, latency);
        }
    }

    void markFailed() {
        if (!enabled_) return;
        failed_ = true;
        if (type_ == OperationType::Read) {
            TentMetrics::instance().recordReadFailed(tp_);
        } else {
            TentMetrics::instance().recordWriteFailed(tp_);
        }
    }

   private:
    OperationType type_;
    TransportType tp_;
    size_t bytes_;
    std::chrono::steady_clock::time_point start_;
    bool enabled_;
    bool failed_ = false;
};

// Convenience macros for recording metrics (enabled version).
// The TransportType argument labels each metric so Prometheus queries can
// break down traffic by transport. For failover, from→to labels the flow.
#define TENT_RECORD_READ_COMPLETED(tp, bytes, latency)                     \
    do {                                                                   \
        if (::mooncake::tent::TentMetrics::isEnabled()) {                  \
            ::mooncake::tent::TentMetrics::instance().recordReadCompleted( \
                tp, bytes, latency);                                       \
        }                                                                  \
    } while (0)

#define TENT_RECORD_WRITE_COMPLETED(tp, bytes, latency)                     \
    do {                                                                    \
        if (::mooncake::tent::TentMetrics::isEnabled()) {                   \
            ::mooncake::tent::TentMetrics::instance().recordWriteCompleted( \
                tp, bytes, latency);                                        \
        }                                                                   \
    } while (0)

#define TENT_RECORD_READ_FAILED(tp)                                         \
    do {                                                                    \
        if (::mooncake::tent::TentMetrics::isEnabled()) {                   \
            ::mooncake::tent::TentMetrics::instance().recordReadFailed(tp); \
        }                                                                   \
    } while (0)

#define TENT_RECORD_WRITE_FAILED(tp)                                         \
    do {                                                                     \
        if (::mooncake::tent::TentMetrics::isEnabled()) {                    \
            ::mooncake::tent::TentMetrics::instance().recordWriteFailed(tp); \
        }                                                                    \
    } while (0)

#define TENT_RECORD_TRANSPORT_FAILOVER(from, to)                               \
    do {                                                                       \
        if (::mooncake::tent::TentMetrics::isEnabled()) {                      \
            ::mooncake::tent::TentMetrics::instance().recordTransportFailover( \
                from, to);                                                     \
        }                                                                      \
    } while (0)

#define TENT_RECORD_BATCH_QUARANTINED()                   \
    do {                                                  \
        if (::mooncake::tent::TentMetrics::isEnabled()) { \
            ::mooncake::tent::TentMetrics::instance()     \
                .recordBatchQuarantined();                \
        }                                                 \
    } while (0)

#define TENT_SCOPED_READ_LATENCY(tp, bytes)                               \
    ::mooncake::tent::ScopedLatencyRecorder _tent_latency_recorder_(      \
        ::mooncake::tent::ScopedLatencyRecorder::OperationType::Read, tp, \
        bytes)

#define TENT_SCOPED_WRITE_LATENCY(tp, bytes)                               \
    ::mooncake::tent::ScopedLatencyRecorder _tent_latency_recorder_(       \
        ::mooncake::tent::ScopedLatencyRecorder::OperationType::Write, tp, \
        bytes)

#define TENT_RECORD_STAGE_LATENCY(stage, tp, latency_us)                  \
    do {                                                                  \
        if (::mooncake::tent::TentMetrics::isEnabled()) {                 \
            ::mooncake::tent::TentMetrics::instance().recordStageLatency( \
                stage, tp, latency_us);                                   \
        }                                                                 \
    } while (0)

#else  // !TENT_METRICS_ENABLED

// No-op stub class for ScopedLatencyRecorder when metrics are disabled
class ScopedLatencyRecorder {
   public:
    enum class OperationType { Read, Write };
    ScopedLatencyRecorder(OperationType, TransportType, size_t) {}
    void markFailed() {}
};

// Zero-overhead macros when metrics are disabled at compile time
#define TENT_RECORD_READ_COMPLETED(tp, bytes, latency) ((void)0)
#define TENT_RECORD_WRITE_COMPLETED(tp, bytes, latency) ((void)0)
#define TENT_RECORD_READ_FAILED(tp) ((void)0)
#define TENT_RECORD_WRITE_FAILED(tp) ((void)0)
#define TENT_RECORD_TRANSPORT_FAILOVER(from, to) ((void)0)
#define TENT_RECORD_BATCH_QUARANTINED() ((void)0)
#define TENT_SCOPED_READ_LATENCY(tp, bytes) ((void)0)
#define TENT_SCOPED_WRITE_LATENCY(tp, bytes) ((void)0)
#define TENT_RECORD_STAGE_LATENCY(stage, tp, latency_us) ((void)0)

#endif  // TENT_METRICS_ENABLED

}  // namespace mooncake::tent
