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

#include "tent/metrics/tent_metrics.h"
#include "http_body_limit.h"

#include <glog/logging.h>
#include <tent/thirdparty/nlohmann/json.h>

#include <array>
#include <chrono>
#include <iomanip>
#include <sstream>
#include <string_view>
#include <unordered_set>

#ifndef TENT_BUILD_VERSION
#define TENT_BUILD_VERSION "unknown"
#endif

#ifndef TENT_GIT_COMMIT
#define TENT_GIT_COMMIT "unknown"
#endif

namespace mooncake::tent {

TentMetrics& TentMetrics::instance() {
    static TentMetrics instance;
    return instance;
}

TentMetrics::~TentMetrics() { shutdown(); }

#if TENT_METRICS_ENABLED

namespace {
constexpr std::array<std::string_view, 2> kSerializationFormatNames{
    "prometheus", "json"};

bool equivalentMetricsConfig(const MetricsConfig& lhs,
                             const MetricsConfig& rhs) {
    return lhs.enabled == rhs.enabled && lhs.http_host == rhs.http_host &&
           lhs.http_port == rhs.http_port &&
           lhs.http_server_threads == rhs.http_server_threads &&
           lhs.report_interval_seconds == rhs.report_interval_seconds;
}

uint64_t unixTimestampSeconds() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
}

std::string escapePrometheusLabelValue(std::string_view value) {
    std::string escaped;
    escaped.reserve(value.size());
    for (char c : value) {
        switch (c) {
            case '\\':
                escaped.append("\\\\");
                break;
            case '"':
                escaped.append("\\\"");
                break;
            case '\n':
                escaped.append("\\n");
                break;
            default:
                escaped.push_back(c);
                break;
        }
    }
    return escaped;
}

const char* operationName(Request::OpCode operation) {
    return operation == Request::READ ? "read" : "write";
}

const char* outcomeName(TransferStatusEnum status) noexcept {
    switch (status) {
        case COMPLETED:
            return "success";
        case TIMEOUT:
            return "timeout";
        case CANCELED:
            return "canceled";
        case FAILED:
        default:
            return "failed";
    }
}

const char* taskFailureReasonName(TentMetrics::TaskFailureReason reason) {
    switch (reason) {
        case TentMetrics::TaskFailureReason::Submit:
            return "submit";
        case TentMetrics::TaskFailureReason::Poll:
            return "poll";
        case TentMetrics::TaskFailureReason::Timeout:
            return "timeout";
        case TentMetrics::TaskFailureReason::Canceled:
            return "canceled";
    }
    return "unknown";
}

const char* streamEventName(TentMetrics::StreamEvent event) {
    switch (event) {
        case TentMetrics::StreamEvent::Queued:
            return "queued";
        case TentMetrics::StreamEvent::AttemptStarted:
            return "attempt_started";
        case TentMetrics::StreamEvent::AttemptSuccess:
            return "attempt_success";
        case TentMetrics::StreamEvent::ConnectStarted:
            return "connect_started";
        case TentMetrics::StreamEvent::ConnectSuccess:
            return "connect_success";
        case TentMetrics::StreamEvent::ConnectionError:
            return "connection_error";
        case TentMetrics::StreamEvent::IoError:
            return "io_error";
        case TentMetrics::StreamEvent::Timeout:
            return "timeout";
        case TentMetrics::StreamEvent::PeerClosed:
            return "peer_closed";
        case TentMetrics::StreamEvent::Canceled:
            return "canceled";
        case TentMetrics::StreamEvent::RemoteError:
            return "remote_error";
        case TentMetrics::StreamEvent::RetryIssued:
            return "retry_issued";
        case TentMetrics::StreamEvent::RetryExhausted:
            return "retry_exhausted";
    }
    return "unknown";
}

const char* streamOutcomeName(TentMetrics::StreamOutcome outcome) {
    switch (outcome) {
        case TentMetrics::StreamOutcome::Success:
            return "success";
        case TentMetrics::StreamOutcome::ConnectionError:
            return "connection_error";
        case TentMetrics::StreamOutcome::IoError:
            return "io_error";
        case TentMetrics::StreamOutcome::Timeout:
            return "timeout";
        case TentMetrics::StreamOutcome::PeerClosed:
            return "peer_closed";
        case TentMetrics::StreamOutcome::Canceled:
            return "canceled";
        case TentMetrics::StreamOutcome::RemoteError:
            return "remote_error";
    }
    return "unknown";
}

TentMetrics::StreamEvent streamOutcomeEvent(
    TentMetrics::StreamOutcome outcome) {
    switch (outcome) {
        case TentMetrics::StreamOutcome::Success:
            return TentMetrics::StreamEvent::AttemptSuccess;
        case TentMetrics::StreamOutcome::ConnectionError:
            return TentMetrics::StreamEvent::ConnectionError;
        case TentMetrics::StreamOutcome::IoError:
            return TentMetrics::StreamEvent::IoError;
        case TentMetrics::StreamOutcome::Timeout:
            return TentMetrics::StreamEvent::Timeout;
        case TentMetrics::StreamOutcome::PeerClosed:
            return TentMetrics::StreamEvent::PeerClosed;
        case TentMetrics::StreamOutcome::Canceled:
            return TentMetrics::StreamEvent::Canceled;
        case TentMetrics::StreamOutcome::RemoteError:
            return TentMetrics::StreamEvent::RemoteError;
    }
    return TentMetrics::StreamEvent::IoError;
}

const char* streamConnectionRoleName(TentMetrics::StreamConnectionRole role) {
    switch (role) {
        case TentMetrics::StreamConnectionRole::Client:
            return "client";
        case TentMetrics::StreamConnectionRole::Server:
            return "server";
    }
    return "unknown";
}

const char* protocolErrorKindName(TentMetrics::ProtocolErrorKind kind) {
    switch (kind) {
        case TentMetrics::ProtocolErrorKind::InvalidSize:
            return "invalid_size";
        case TentMetrics::ProtocolErrorKind::BadMagic:
            return "bad_magic";
        case TentMetrics::ProtocolErrorKind::BadVersion:
            return "bad_version";
        case TentMetrics::ProtocolErrorKind::InvalidReserved:
            return "invalid_reserved";
        case TentMetrics::ProtocolErrorKind::BadOpcode:
            return "bad_opcode";
        case TentMetrics::ProtocolErrorKind::BadLength:
            return "bad_length";
        case TentMetrics::ProtocolErrorKind::InvalidStatus:
            return "invalid_status";
        case TentMetrics::ProtocolErrorKind::RequestIdMismatch:
            return "request_id_mismatch";
        case TentMetrics::ProtocolErrorKind::CommittedLengthMismatch:
            return "committed_length_mismatch";
    }
    return "invalid_reserved";
}
}  // namespace

Status TentMetrics::initialize(const MetricsConfig& config) {
    // Validate configuration before touching initialized_. An invalid config
    // (e.g. port 0, zero HTTP threads) would otherwise cause confusing
    // failures inside initHttpServer(); fail fast with a clear error instead.
    // Validate before taking the lifecycle lock to keep invalid calls cheap.
    std::string error_msg;
    if (!MetricsConfigLoader::validateConfig(config, &error_msg)) {
        LOG(ERROR) << "Invalid TENT metrics config: " << error_msg
                   << "; metrics disabled";
        return Status::InvalidArgument(
            "Invalid TENT metrics config: " + error_msg + LOC_MARK);
    }

    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    if (initialized_.load(std::memory_order_acquire)) {
        if (equivalentMetricsConfig(config_, config)) return Status::OK();

        LOG(WARNING) << "TENT metrics already initialized with a different "
                        "configuration";
        return Status::InvalidArgument(
            "TENT metrics already initialized with a different "
            "configuration" LOC_MARK);
    }

    config_ = config;

    // Set runtime enabled state from config
    runtime_enabled_.store(config_.enabled, std::memory_order_relaxed);

    // The metric objects and pointer registries live for the process lifetime.
    // Build them once so a late serializer from the previous lifecycle cannot
    // race with vector reassignment during re-initialization.
    if (counters_.empty()) registerMetrics();

    // Initialize and start HTTP server on the configured port. If the port is
    // busy (e.g. another rank was given the same port), degrade to log-only
    // metrics rather than falsely reporting a listening endpoint.
    Status http_status = initHttpServer();
    const bool http_ok = http_status.ok();
    if (!http_ok) {
        http_start_failures_.fetch_add(1, std::memory_order_relaxed);
        LOG(WARNING) << "TENT metrics HTTP endpoint unavailable on "
                     << config_.http_host << ":" << config_.http_port << " ("
                     << http_status.ToString()
                     << "); continuing with log-only metrics";
    }

    // Publish initialized only after config, runtime state, metric registries,
    // and HTTP state are ready. Accounting starts are released last so every
    // successful start can safely reach its matching finish path.
    initialized_.store(true, std::memory_order_release);
    accounting_ready_.store(true, std::memory_order_release);

    // Start periodic metric reporting thread if interval > 0
    if (config_.report_interval_seconds > 0) {
        metric_report_running_ = true;
        metric_report_thread_ = std::thread([this]() {
            while (metric_report_running_) {
                std::string summary = getSummaryString();
                LOG(INFO) << "TENT Metrics: " << summary;

                // Use condition variable for interruptible sleep
                std::unique_lock<std::mutex> lock(metric_report_mutex_);
                metric_report_cv_.wait_for(
                    lock, std::chrono::seconds(config_.report_interval_seconds),
                    [this]() { return !metric_report_running_.load(); });
            }
        });
    }

    if (http_ok) {
        LOG(INFO) << "TENT metrics initialized successfully, HTTP server "
                     "listening on "
                  << config_.http_host << ":"
                  << bound_http_port_.load(std::memory_order_relaxed)
                  << ", runtime_enabled="
                  << (runtime_enabled_.load() ? "true" : "false");
    } else {
        LOG(INFO) << "TENT metrics initialized in log-only mode (HTTP endpoint "
                     "disabled), runtime_enabled="
                  << (runtime_enabled_.load() ? "true" : "false");
    }
    return Status::OK();
}

Status TentMetrics::initHttpServer() {
    using namespace coro_http;

    // Create HTTP server with configurable threads on the configured port.
    // Port assignment is intentionally deterministic: co-located ranks should
    // be given distinct ports explicitly (e.g. base_port + local_rank), not
    // auto-scanned, so a rank's metrics port stays predictable.
    http_server_ = std::make_unique<coro_http_server>(
        config_.http_server_threads, config_.http_port);
    // Copied onto each connection at accept time.
    http_server_->set_max_http_body_size(kMaxHttpBodyBytes);

    registerHttpHandlers();

    // Start the HTTP server asynchronously. async_start() returns a future that
    // already holds a result ONLY when startup failed (e.g. the port is already
    // in use); on success the future stays pending while the server keeps
    // running. Same idiom as mooncake-store's rpc_service.cpp /
    // real_client.cpp.
    auto ec = http_server_->async_start();
    if (ec.hasResult()) {
        http_server_.reset();
        return Status::RpcServiceError(
            "Failed to start TENT metrics HTTP server" LOC_MARK);
    }

    // Record the bound port (read by httpPort() from other threads, so it must
    // be the atomic, not config_).
    bound_http_port_.store(config_.http_port, std::memory_order_relaxed);
    return Status::OK();
}

void TentMetrics::registerHttpHandlers() {
    using namespace coro_http;

    // Register /metrics endpoint for Prometheus
    http_server_->set_http_handler<GET>(
        "/metrics", [this](coro_http_request& req, coro_http_response& resp) {
            std::string metrics;
            resp.add_header("Content-Type", "text/plain; version=0.0.4");
            if (tryGetPrometheusMetrics(metrics)) {
                resp.set_status_and_content(status_type::ok,
                                            std::move(metrics));
            } else {
                resp.set_status_and_content(
                    status_type::internal_server_error,
                    "Failed to serialize Prometheus metrics\n");
            }
        });

    // Register /metrics/summary endpoint for human-readable summary
    http_server_->set_http_handler<GET>(
        "/metrics/summary",
        [this](coro_http_request& req, coro_http_response& resp) {
            std::string summary = getSummaryString();
            resp.add_header("Content-Type", "text/plain");
            resp.set_status_and_content(status_type::ok, std::move(summary));
        });

    // Register /metrics/json endpoint for JSON format
    http_server_->set_http_handler<GET>(
        "/metrics/json",
        [this](coro_http_request& req, coro_http_response& resp) {
            std::string json;
            resp.add_header("Content-Type", "application/json");
            if (tryGetJsonMetrics(json)) {
                resp.set_status_and_content(status_type::ok, std::move(json));
            } else {
                resp.set_status_and_content(
                    status_type::internal_server_error,
                    R"({"error":"Failed to serialize metrics"})");
            }
        });

    // Register /health endpoint for health check
    http_server_->set_http_handler<GET>(
        "/health", [](coro_http_request& req, coro_http_response& resp) {
            resp.add_header("Content-Type", "text/plain");
            resp.set_status_and_content(status_type::ok, "OK");
        });
}

void TentMetrics::shutdown() {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    if (!initialized_) return;

    // Reject new accounting starts before teardown. Already-started pairs can
    // still close through their TaskInfo token while initialized_ remains set.
    accounting_ready_.store(false, std::memory_order_release);

    // Stop metric reporting thread
    metric_report_running_ = false;
    metric_report_cv_.notify_all();  // Wake up the sleeping thread immediately
    if (metric_report_thread_.joinable()) {
        metric_report_thread_.join();
    }

    // Stop HTTP server
    if (http_server_) {
        http_server_->stop();
        http_server_.reset();
    }

    // Keep the process-lifetime metric pointer registries intact. Public
    // serializers that observed initialized_ before shutdown may still be
    // finishing, and the metric objects themselves remain valid. A later
    // initialize() reuses these immutable registries.

    // Reset bound port so httpPort() returns 0 after shutdown, not a stale
    // port from a previous initialization. Without this, a re-initialize
    // that fails to bind would cause httpPort() to report the old port.
    bound_http_port_.store(0, std::memory_order_relaxed);

    initialized_ = false;
    LOG(INFO) << "TENT metrics shutdown complete";
}

void TentMetrics::registerMetrics() {
    // Register all counters as base metric_t* pointers so that counters with
    // different label arities (N=1 per-transport, N=2 failover from→to and
    // transport-attempt operation labels) share one vector for Prometheus
    // serialize(). CachedDynamicCounter is-a basic_dynamic_counter, so its
    // ylt serialize() output is unchanged.
    counters_ = {
        &read_bytes_total_,
        &write_bytes_total_,
        &read_requests_total_,
        &write_requests_total_,
        &read_failures_total_,
        &write_failures_total_,
        &failover_total_,
        &transport_attempts_total_,
        &transport_attempt_failures_total_,
        &logical_requests_started_total_,
        &logical_request_outcomes_total_,
        &transport_attempt_outcomes_total_,
        &task_failures_total_,
        &deadline_infeasible_total_,
        &quarantined_batches_total_,
        &mnnvl_events_total_,
        &stream_events_total_,
        &protocol_errors_total_,
        &tcp_retransmissions_total_,
    };

    gauges_ = {
        &inflight_attempts_,
        &logical_requests_inflight_,
        &stream_queue_depth_,
        &stream_busy_workers_,
        &stream_admitted_tasks_,
        &stream_admitted_bytes_,
        &registered_buffer_bytes_,
    };

    // Register the N=1 per-transport histograms for unified serialization.
    // The N=2 transport_attempt_latency_ histogram is serialized separately
    // (it can't share this N=1-typed vector); see getPrometheusMetrics /
    // getJsonMetrics.
    histograms_ = {
        &read_latency_, &write_latency_,    &read_size_,      &write_size_,
        &deadline_mlu_, &stage_queue_wait_, &stage_dispatch_, &stage_transport_,
    };

    preResolveAccountingMetrics();
}

size_t TentMetrics::outcomeIndex(TransferStatusEnum status) noexcept {
    switch (status) {
        case COMPLETED:
            return 0;
        case FAILED:
            return 1;
        case TIMEOUT:
            return 2;
        case CANCELED:
            return 3;
        default:
            return 1;
    }
}

void TentMetrics::preResolveAccountingMetrics() {
    constexpr std::array<Request::OpCode, kOperationDomain> operations{
        Request::READ, Request::WRITE};
    constexpr std::array<TransferStatusEnum, kOutcomeValueDomain> outcomes{
        COMPLETED, FAILED, TIMEOUT, CANCELED};

    for (Request::OpCode operation : operations) {
        const size_t operation_slot = operationSlot(operation);
        const std::array<std::string, 1> operation_label{
            operationName(operation)};
        logical_requests_started_total_.preResolve(operation_slot,
                                                   operation_label);
        logical_requests_inflight_.preResolve(operation_slot, operation_label);
        for (TransferStatusEnum outcome : outcomes) {
            logical_request_outcomes_total_.preResolve(
                logicalOutcomeSlot(operation, outcome),
                std::array<std::string, 2>{operationName(operation),
                                           outcomeName(outcome)});
        }
    }

    for (size_t transport = 0; transport < kTransportDomain; ++transport) {
        const auto tp = static_cast<TransportType>(transport);
        inflight_attempts_.preResolve(
            transportSlot(tp),
            std::array<std::string, 1>{transportTypeName(tp)});
        for (Request::OpCode operation : operations) {
            const size_t attempt_slot = attemptSlot(tp, operation);
            const std::array<std::string, 2> attempt_label{
                transportTypeName(tp), operationName(operation)};
            transport_attempts_total_.preResolve(attempt_slot, attempt_label);
            transport_attempt_failures_total_.preResolve(attempt_slot,
                                                         attempt_label);
            transport_attempt_latency_.preResolve(attempt_slot, attempt_label);
            for (TransferStatusEnum outcome : outcomes) {
                transport_attempt_outcomes_total_.preResolve(
                    attemptOutcomeSlot(tp, operation, outcome),
                    std::array<std::string, 3>{transportTypeName(tp),
                                               operationName(operation),
                                               outcomeName(outcome)});
            }
        }
    }
}

void TentMetrics::recordReadCompleted(TransportType tp, size_t bytes,
                                      double latency_seconds) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;

    const size_t slot = transportSlot(tp);
    // The label is only constructed on the first use of this slot (cache
    // miss); the steady state is a relaxed atomic add.
    auto label = [tp] {
        return std::array<std::string, 1>{transportTypeName(tp)};
    };
    auto bytes_val = static_cast<int64_t>(bytes);
    read_bytes_total_.incCached(slot, label, bytes_val);
    read_requests_total_.incCached(slot, label);
    read_size_.observeCached(slot, label, bytes_val);
    if (latency_seconds > 0.0) {
        int64_t latency_us = static_cast<int64_t>(latency_seconds * 1000000.0);
        read_latency_.observeCached(slot, label, latency_us);
    }
}

void TentMetrics::recordWriteCompleted(TransportType tp, size_t bytes,
                                       double latency_seconds) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;

    const size_t slot = transportSlot(tp);
    auto label = [tp] {
        return std::array<std::string, 1>{transportTypeName(tp)};
    };
    auto bytes_val = static_cast<int64_t>(bytes);
    write_bytes_total_.incCached(slot, label, bytes_val);
    write_requests_total_.incCached(slot, label);
    write_size_.observeCached(slot, label, bytes_val);
    if (latency_seconds > 0.0) {
        int64_t latency_us = static_cast<int64_t>(latency_seconds * 1000000.0);
        write_latency_.observeCached(slot, label, latency_us);
    }
}

void TentMetrics::recordDeadlineMLU(TransportType tp, double mlu) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    if (mlu < 0.0) return;
    const size_t slot = transportSlot(tp);
    auto label = [tp] {
        return std::array<std::string, 1>{transportTypeName(tp)};
    };
    auto mlu_permille = static_cast<int64_t>(mlu * 1000.0);
    deadline_mlu_.observeCached(slot, label, mlu_permille);
}

void TentMetrics::recordDeadlineInfeasible(TransportType tp) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    deadline_infeasible_total_.incCached(transportSlot(tp), [tp] {
        return std::array<std::string, 1>{transportTypeName(tp)};
    });
}

void TentMetrics::recordBatchQuarantined() {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    quarantined_batches_total_.inc();
}

void TentMetrics::recordTaskFailure(TransportType tp,
                                    TaskFailureReason reason) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    task_failures_total_.incCached(taskFailureSlot(tp, reason), [tp, reason] {
        return std::array<std::string, 2>{transportTypeName(tp),
                                          taskFailureReasonName(reason)};
    });
}

bool TentMetrics::recordLogicalRequestStarted(
    Request::OpCode operation) noexcept {
    if (!accounting_ready_.load(std::memory_order_acquire) ||
        !runtime_enabled_.load(std::memory_order_relaxed)) {
        return false;
    }
    const size_t slot = operationSlot(operation);
    logical_requests_started_total_.incResolved(slot);
    logical_requests_inflight_.incResolved(slot);
    return true;
}

void TentMetrics::recordLogicalRequestFinished(
    Request::OpCode operation, TransferStatusEnum status) noexcept {
    if (!initialized_.load(std::memory_order_relaxed)) return;
    logical_request_outcomes_total_.incResolved(
        logicalOutcomeSlot(operation, status));
    logical_requests_inflight_.incResolved(operationSlot(operation), -1);
}

void TentMetrics::recordStreamEvent(TransportType transport,
                                    Request::OpCode operation,
                                    StreamEvent event, int64_t count) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed) ||
        count <= 0)
        return;
    stream_events_total_.incCached(
        streamEventSlot(transport, operation, event),
        [transport, operation, event] {
            return std::array<std::string, 3>{transportTypeName(transport),
                                              operationName(operation),
                                              streamEventName(event)};
        },
        count);
}

void TentMetrics::recordStreamAttempt(TransportType transport,
                                      Request::OpCode operation,
                                      StreamOutcome outcome,
                                      double latency_us) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    recordStreamEvent(transport, operation, streamOutcomeEvent(outcome));
    if (latency_us < 0.0) return;
    stream_attempt_latency_.observeCached(
        streamAttemptSlot(transport, operation, outcome),
        [transport, operation, outcome] {
            return std::array<std::string, 3>{transportTypeName(transport),
                                              operationName(operation),
                                              streamOutcomeName(outcome)};
        },
        static_cast<int64_t>(latency_us));
}

void TentMetrics::recordStreamQueueWait(TransportType transport,
                                        Request::OpCode operation,
                                        double latency_us) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed) ||
        latency_us < 0.0)
        return;
    stream_queue_wait_.observeCached(
        streamOperationSlot(transport, operation),
        [transport, operation] {
            return std::array<std::string, 2>{transportTypeName(transport),
                                              operationName(operation)};
        },
        static_cast<int64_t>(latency_us));
}

void TentMetrics::recordStreamQueueDepth(TransportType transport,
                                         int64_t delta) {
    if (!initialized_ || delta == 0) return;
    stream_queue_depth_.incCached(
        transportSlot(transport),
        [transport] {
            return std::array<std::string, 1>{transportTypeName(transport)};
        },
        delta);
}

void TentMetrics::recordStreamBusyWorkers(TransportType transport,
                                          int64_t delta) {
    if (!initialized_ || delta == 0) return;
    stream_busy_workers_.incCached(
        transportSlot(transport),
        [transport] {
            return std::array<std::string, 1>{transportTypeName(transport)};
        },
        delta);
}

void TentMetrics::recordStreamAdmission(TransportType transport,
                                        int64_t task_delta,
                                        int64_t byte_delta) {
    if (!initialized_) return;
    auto labels = [transport] {
        return std::array<std::string, 1>{transportTypeName(transport)};
    };
    const size_t slot = transportSlot(transport);
    if (task_delta != 0)
        stream_admitted_tasks_.incCached(slot, labels, task_delta);
    if (byte_delta != 0)
        stream_admitted_bytes_.incCached(slot, labels, byte_delta);
}

void TentMetrics::recordStreamConnection(TransportType transport,
                                         StreamConnectionRole role,
                                         int64_t delta) {
    if (!initialized_ || delta == 0) return;
    stream_connections_.incCached(
        streamConnectionSlot(transport, role),
        [transport, role] {
            return std::array<std::string, 2>{transportTypeName(transport),
                                              streamConnectionRoleName(role)};
        },
        delta);
}

void TentMetrics::recordProtocolError(TransportType transport,
                                      ProtocolErrorKind kind) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    protocol_errors_total_.incCached(
        protocolErrorSlot(transport, kind), [transport, kind] {
            return std::array<std::string, 2>{transportTypeName(transport),
                                              protocolErrorKindName(kind)};
        });
}

void TentMetrics::recordTcpSocketSample(TransportType transport,
                                        StreamConnectionRole role,
                                        uint32_t retransmit_delta,
                                        uint32_t rtt_us,
                                        uint32_t congestion_window_segments) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    const size_t slot = streamConnectionSlot(transport, role);
    auto labels = [transport, role] {
        return std::array<std::string, 2>{transportTypeName(transport),
                                          streamConnectionRoleName(role)};
    };
    if (retransmit_delta != 0) {
        tcp_retransmissions_total_.incCached(slot, labels, retransmit_delta);
    }
    tcp_rtt_us_.observeCached(slot, labels, rtt_us);
    tcp_congestion_window_segments_.observeCached(slot, labels,
                                                  congestion_window_segments);
}

// Gauge updates below deliberately ignore runtime_enabled_: gauges track
// engine state through paired add/sub operations (attempt start/finish,
// register/unregister), and skipping one half of a pair across a
// setEnabled() transition would permanently corrupt the value. Counters and
// histograms are samples and may be dropped while disabled; gauges are not.
void TentMetrics::recordInflightAttemptStarted(TransportType tp) {
    if (!initialized_) return;
    inflight_attempts_.incResolved(transportSlot(tp));
}

void TentMetrics::recordInflightAttemptFinished(TransportType tp) {
    if (!initialized_) return;
    inflight_attempts_.incResolved(transportSlot(tp), -1);
}

void TentMetrics::recordMnnvlEvent(MnnvlEvent event) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    static constexpr const char* names[] = {"fabric_fallback", "strict_failure",
                                            "pool_hit", "pool_miss",
                                            "completion_query"};
    const size_t slot = static_cast<size_t>(event);
    if (slot >= 5) return;
    mnnvl_events_total_.incCached(
        slot, [slot] { return std::array<std::string, 1>{names[slot]}; });
}

void TentMetrics::recordRegisteredBufferBytes(TransportType tp, int64_t delta) {
    if (!initialized_) return;
    registered_buffer_bytes_.incCached(
        transportSlot(tp),
        [tp] { return std::array<std::string, 1>{transportTypeName(tp)}; },
        delta);
}

void TentMetrics::recordStageLatency(Stage stage, TransportType tp,
                                     double latency_us) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    if (latency_us < 0.0) return;
    const size_t slot = transportSlot(tp);
    auto label = [tp] {
        return std::array<std::string, 1>{transportTypeName(tp)};
    };
    int64_t val = static_cast<int64_t>(latency_us);
    switch (stage) {
        case Stage::QueueWait:
            stage_queue_wait_.observeCached(slot, label, val);
            break;
        case Stage::Dispatch:
            stage_dispatch_.observeCached(slot, label, val);
            break;
        case Stage::Transport:
            stage_transport_.observeCached(slot, label, val);
            break;
    }
}

void TentMetrics::recordReadFailed(TransportType tp) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    const size_t slot = transportSlot(tp);
    auto label = [tp] {
        return std::array<std::string, 1>{transportTypeName(tp)};
    };
    read_failures_total_.incCached(slot, label);
    read_requests_total_.incCached(slot, label);
}

void TentMetrics::recordWriteFailed(TransportType tp) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    const size_t slot = transportSlot(tp);
    auto label = [tp] {
        return std::array<std::string, 1>{transportTypeName(tp)};
    };
    write_failures_total_.incCached(slot, label);
    write_requests_total_.incCached(slot, label);
}

void TentMetrics::recordTransportFailover(TransportType from,
                                          TransportType to) {
    if (!initialized_ || !runtime_enabled_.load(std::memory_order_relaxed))
        return;
    // Rare event on a large (transport × transport) label domain: plain
    // locked path, no cached cells.
    failover_total_.inc(std::array<std::string, 2>{transportTypeName(from),
                                                   transportTypeName(to)});
}

bool TentMetrics::recordTransportAttemptStarted(
    TransportType tp, Request::OpCode operation) noexcept {
    if (!accounting_ready_.load(std::memory_order_acquire) ||
        !runtime_enabled_.load(std::memory_order_relaxed)) {
        return false;
    }
    const size_t slot = attemptSlot(tp, operation);
    transport_attempts_total_.incResolved(slot);
    inflight_attempts_.incResolved(transportSlot(tp));
    return true;
}

void TentMetrics::recordTransportAttemptFinished(TransportType tp,
                                                 Request::OpCode operation,
                                                 TransferStatusEnum status,
                                                 double latency_us) noexcept {
    if (!initialized_.load(std::memory_order_relaxed)) return;
    const size_t slot = attemptSlot(tp, operation);
    if (status == FAILED) {
        transport_attempt_failures_total_.incResolved(slot);
    }
    transport_attempt_outcomes_total_.incResolved(
        attemptOutcomeSlot(tp, operation, status));
    if (latency_us >= 0.0) {
        auto latency_val = static_cast<int64_t>(latency_us);
        transport_attempt_latency_.observeResolved(slot, latency_val);
    }
    inflight_attempts_.incResolved(transportSlot(tp), -1);
}

bool TentMetrics::serializeWithAccounting(
    size_t format, std::string& result,
    const std::function<void(std::string&, uint64_t)>& serializer) {
    serialization_attempts_[format].fetch_add(1, std::memory_order_relaxed);
    try {
        result.clear();
        const uint64_t success_timestamp = unixTimestampSeconds();
        serializer(result, success_timestamp);
        last_serialization_success_timestamp_seconds_[format].store(
            success_timestamp, std::memory_order_relaxed);
        return true;
    } catch (const std::exception& e) {
        serialization_failures_[format].fetch_add(1, std::memory_order_relaxed);
        result.clear();
        LOG(ERROR) << "Failed to serialize "
                   << kSerializationFormatNames[format]
                   << " metrics: " << e.what();
        return false;
    } catch (...) {
        serialization_failures_[format].fetch_add(1, std::memory_order_relaxed);
        result.clear();
        LOG(ERROR) << "Failed to serialize "
                   << kSerializationFormatNames[format]
                   << " metrics: unknown exception";
        return false;
    }
}

bool TentMetrics::tryGetPrometheusMetrics(std::string& result) {
    if (!initialized_) {
        result.clear();
        return false;
    }

    return serializeWithAccounting(
        kPrometheusFormat, result,
        [this](std::string& output, uint64_t success_timestamp) {
            output.reserve(kPrometheusBufferSize);

            // Counters: ylt's counter_t::serialize() is reliable — no evidence
            // of silent drops in practice. Kept as-is.
            for (auto* counter : counters_) {
                std::string tmp;
                counter->serialize(tmp);
                output += tmp;
            }

            for (const auto& hist : histograms_) {
                serializeHistogramPrometheus(*hist, output);
            }
            // N=2 transport-attempt latency histogram (labels: transport,
            // operation) goes through the same helper, instantiated for N=2.
            serializeHistogramPrometheus(transport_attempt_latency_, output);
            serializeHistogramPrometheus(stream_attempt_latency_, output);
            serializeHistogramPrometheus(stream_queue_wait_, output);
            serializeHistogramPrometheus(tcp_rtt_us_, output);
            serializeHistogramPrometheus(tcp_congestion_window_segments_,
                                         output);

            // Gauges: current value per label.
            for (auto* gauge : gauges_) {
                serializeGaugePrometheus(*gauge, output);
            }
            serializeGaugePrometheus(stream_connections_, output);

            appendSelfMetricsPrometheus(output, success_timestamp);
        });
}

std::string TentMetrics::getPrometheusMetrics() {
    std::string result;
    tryGetPrometheusMetrics(result);
    return result;
}

namespace {
// Sum values across all label combos of a dynamic counter. Works with both
// raw pointers (counter members) and shared_ptr (histogram bucket counters).
template <typename CounterPtr>
int64_t sumCounterValues(CounterPtr counter) {
    int64_t total = 0;
    for (auto& e : counter->copy()) {
        total += e->value.load(std::memory_order_relaxed);
    }
    return total;
}

template <uint8_t N>
void serializeHistogramToJson(nlohmann::json& root,
                              metrics::CachedDynamicHistogram<N>& hist) {
    auto bucket_counters = hist.bucketCounters();
    const auto& boundaries = hist.boundaries();
    int64_t total_count = 0;
    int64_t total_sum = 0;
    nlohmann::json buckets_obj;
    for (size_t i = 0; i < bucket_counters.size(); ++i) {
        int64_t bucket_total = sumCounterValues(bucket_counters[i]);
        total_count += bucket_total;
        if (i < boundaries.size()) {
            buckets_obj[std::to_string(static_cast<int64_t>(boundaries[i]))] =
                bucket_total;
        }
    }
    // The sum counter is maintained by the histogram itself (one add per
    // observe), matching the Prometheus path.
    for (auto& e : hist.sumCounter()->copy()) {
        total_sum += e->value.load();
    }
    nlohmann::json hist_obj;
    hist_obj["count"] = total_count;
    hist_obj["sum"] = total_sum;
    hist_obj["buckets"] = buckets_obj;
    root[hist.name()] = hist_obj;
}
}  // namespace

template <uint8_t N>
void TentMetrics::serializeHistogramPrometheus(
    metrics::CachedDynamicHistogram<N>& hist, std::string& out) const {
    // Walk the same bucket-counter / sum-counter data the JSON path uses, so
    // the two endpoints cannot drift.
    //
    // Templated over label arity N: the per-transport histograms are N=1 and
    // the transport-attempt latency histogram is N=2. For N=1 the emitted
    // text is byte-identical to the original single-label implementation.
    auto bucket_counters = hist.bucketCounters();
    if (bucket_counters.empty()) return;

    const auto& boundaries = hist.boundaries();
    const auto& label_names = hist.labelsName();

    // A unique key per label tuple, used to dedup combos and look up the sum.
    auto combo_key = [](const std::array<std::string, N>& lv) {
        std::string k;
        for (uint8_t i = 0; i < N; ++i) {
            k.append(lv[i]);
            k.push_back('\x1f');  // separator that cannot appear in a label
        }
        return k;
    };
    // Render `name0="v0",name1="v1"` for a label tuple (no surrounding braces).
    auto append_labels = [&](std::string& dst,
                             const std::array<std::string, N>& lv) {
        for (uint8_t i = 0; i < N; ++i) {
            if (i) dst.append(",");
            dst.append(label_names[i]).append("=\"").append(lv[i]).append("\"");
        }
    };

    // Build the union of label combos across ALL buckets. A bucket counter
    // only sees a combo after that combo has been observed in that bucket,
    // so no single bucket sees every combo: e.g. queue_wait (sub-us ->
    // bucket[0]) and transport_us (>=100us -> higher buckets) live in
    // disjoint buckets. Unioning across buckets recovers the full set.
    std::vector<const std::array<std::string, N>*> label_combos;
    std::unordered_set<std::string> seen;
    for (auto* bucket_counter : bucket_counters) {
        for (auto& e : bucket_counter->copy()) {
            if (seen.insert(combo_key(e->label)).second) {
                label_combos.push_back(&e->label);
            }
        }
    }
    if (label_combos.empty()) return;

    // Pre-compute per-combo total counts so we can (a) skip totally-empty
    // combos and (b) decide whether to emit the # HELP / # TYPE header at
    // all. A combo with sum==0 but real observations is still emitted.
    std::vector<std::pair<const std::array<std::string, N>*, int64_t>>
        active_combos;
    for (auto* labels_value : label_combos) {
        int64_t total_count = 0;
        for (auto* bucket_counter : bucket_counters) {
            total_count += bucket_counter->value(*labels_value);
        }
        if (total_count > 0) {
            active_combos.emplace_back(labels_value, total_count);
        }
    }
    if (active_combos.empty()) return;

    // Read back the per-combo sum from the histogram's sum counter
    // (maintained alongside each observe() call). copy() returns a vector of
    // {label, value} pairs; build a lookup map for O(1) access per combo.
    std::unordered_map<std::string, int64_t> sum_by_combo;
    for (auto& e : hist.sumCounter()->copy()) {
        sum_by_combo[combo_key(e->label)] = e->value.load();
    }

    const std::string& name = hist.name();
    const std::string help_str{hist.help()};

    // Emit the header once per metric (matches ylt's serialize_head()).
    out.append("# HELP ").append(name).append(" ").append(help_str).append(
        "\n");
    out.append("# TYPE ").append(name).append(" histogram\n");

    for (auto& [labels_value, total_count] : active_combos) {
        int64_t cumulative = 0;
        for (size_t i = 0; i < bucket_counters.size(); ++i) {
            cumulative += bucket_counters[i]->value(*labels_value);
            out.append(name).append("_bucket{");
            append_labels(out, *labels_value);
            out.append(",");
            if (i < boundaries.size()) {
                out.append("le=\"")
                    .append(std::to_string(boundaries[i]))
                    .append("\"} ");
            } else {
                out.append("le=\"+Inf\"} ");
            }
            out.append(std::to_string(cumulative)).append("\n");
        }

        // _sum: read from the sum counter maintained by each observe() call.
        // Falls back to 0 if the combo is not yet in the counter (should not
        // happen for active combos, but defensive).
        int64_t total_sum = 0;
        auto it = sum_by_combo.find(combo_key(*labels_value));
        if (it != sum_by_combo.end()) {
            total_sum = it->second;
        }
        out.append(name).append("_sum{");
        append_labels(out, *labels_value);
        out.append("} ").append(std::to_string(total_sum)).append("\n");

        out.append(name).append("_count{");
        append_labels(out, *labels_value);
        out.append("} ").append(std::to_string(total_count)).append("\n");
    }
}

template <uint8_t N>
void TentMetrics::serializeGaugePrometheus(
    metrics::CachedDynamicCounter<N>& gauge, std::string& out) const {
    auto cells = gauge.copy();
    if (cells.empty()) return;
    const std::string& name = gauge.str_name();
    out.append("# HELP ")
        .append(name)
        .append(" ")
        .append(gauge.help())
        .append("\n");
    out.append("# TYPE ").append(name).append(" gauge\n");
    for (auto& e : cells) {
        out.append(name).append("{");
        for (uint8_t i = 0; i < N; ++i) {
            if (i != 0) out.append(",");
            out.append(gauge.labels_name()[i])
                .append("=\"")
                .append(escapePrometheusLabelValue(e->label[i]))
                .append("\"");
        }
        out.append("} ")
            .append(std::to_string(e->value.load(std::memory_order_relaxed)))
            .append("\n");
    }
}

void TentMetrics::appendSelfMetricsPrometheus(
    std::string& out, uint64_t prometheus_success_timestamp) const {
    const auto append_scalar = [&out](std::string_view name,
                                      std::string_view help,
                                      std::string_view type, uint64_t value) {
        out.append("# HELP ")
            .append(name)
            .append(" ")
            .append(help)
            .append("\n# TYPE ")
            .append(name)
            .append(" ")
            .append(type)
            .append("\n")
            .append(name)
            .append(" ")
            .append(std::to_string(value))
            .append("\n");
    };

    out.append(
           "# HELP tent_metrics_build_info TENT metrics build information\n")
        .append("# TYPE tent_metrics_build_info gauge\n")
        .append("tent_metrics_build_info{version=\"")
        .append(escapePrometheusLabelValue(TENT_BUILD_VERSION))
        .append("\",commit=\"")
        .append(escapePrometheusLabelValue(TENT_GIT_COMMIT))
        .append("\"} 1\n");

    append_scalar("tent_metrics_runtime_enabled",
                  "Whether runtime transfer metric recording is enabled",
                  "gauge", isEnabled() ? 1 : 0);
    append_scalar(
        "tent_metrics_http_server_up",
        "Whether the TENT metrics HTTP server is listening", "gauge",
        bound_http_port_.load(std::memory_order_relaxed) != 0 ? 1 : 0);
    append_scalar("tent_metrics_http_start_failures_total",
                  "Total failed TENT metrics HTTP server start attempts",
                  "counter",
                  http_start_failures_.load(std::memory_order_relaxed));

    const auto append_by_format =
        [&out, prometheus_success_timestamp](
            std::string_view name, std::string_view help, std::string_view type,
            const std::array<std::atomic<uint64_t>, kSerializationFormatCount>&
                values,
            bool include_current_prometheus_success) {
            out.append("# HELP ")
                .append(name)
                .append(" ")
                .append(help)
                .append("\n# TYPE ")
                .append(name)
                .append(" ")
                .append(type)
                .append("\n");
            for (size_t i = 0; i < kSerializationFormatCount; ++i) {
                const uint64_t value =
                    i == kPrometheusFormat && include_current_prometheus_success
                        ? prometheus_success_timestamp
                        : values[i].load(std::memory_order_relaxed);
                out.append(name)
                    .append("{format=\"")
                    .append(kSerializationFormatNames[i])
                    .append("\"} ")
                    .append(std::to_string(value))
                    .append("\n");
            }
        };

    append_by_format("tent_metrics_serialization_attempts_total",
                     "Total TENT metrics serialization attempts by format",
                     "counter", serialization_attempts_, false);
    append_by_format("tent_metrics_serialization_failures_total",
                     "Total failed TENT metrics serializations by format",
                     "counter", serialization_failures_, false);
    append_by_format(
        "tent_metrics_last_success_timestamp_seconds",
        "Unix timestamp of the last successful TENT metrics serialization",
        "gauge", last_serialization_success_timestamp_seconds_, true);
}

bool TentMetrics::tryGetJsonMetrics(std::string& result) {
    if (!initialized_) {
        result.clear();
        return false;
    }

    return serializeWithAccounting(
        kJsonFormat, result,
        [this](std::string& output, uint64_t success_timestamp) {
            nlohmann::json root;

            // Counters: aggregate (sum) across all transport label values so
            // the JSON endpoint stays a simple flat {name: total} view.
            // Per-transport breakdown is available via the Prometheus endpoint.
            root[read_bytes_total_.str_name()] =
                sumCounterValues(&read_bytes_total_);
            root[write_bytes_total_.str_name()] =
                sumCounterValues(&write_bytes_total_);
            root[read_requests_total_.str_name()] =
                sumCounterValues(&read_requests_total_);
            root[write_requests_total_.str_name()] =
                sumCounterValues(&write_requests_total_);
            root[read_failures_total_.str_name()] =
                sumCounterValues(&read_failures_total_);
            root[write_failures_total_.str_name()] =
                sumCounterValues(&write_failures_total_);
            for (auto& cell : mnnvl_events_total_.copy()) {
                root["tent_mnnvl_" + cell->label[0] + "_total"] =
                    cell->value.load(std::memory_order_relaxed);
            }
            root[failover_total_.str_name()] =
                sumCounterValues(&failover_total_);
            root[transport_attempts_total_.str_name()] =
                sumCounterValues(&transport_attempts_total_);
            root[transport_attempt_failures_total_.str_name()] =
                sumCounterValues(&transport_attempt_failures_total_);
            root[logical_requests_started_total_.str_name()] =
                sumCounterValues(&logical_requests_started_total_);
            root[logical_request_outcomes_total_.str_name()] =
                sumCounterValues(&logical_request_outcomes_total_);
            root[transport_attempt_outcomes_total_.str_name()] =
                sumCounterValues(&transport_attempt_outcomes_total_);
            root[task_failures_total_.str_name()] =
                sumCounterValues(&task_failures_total_);
            root[deadline_infeasible_total_.str_name()] =
                sumCounterValues(&deadline_infeasible_total_);
            root[quarantined_batches_total_.str_name()] =
                static_cast<int64_t>(quarantined_batches_total_.value());
            root[stream_events_total_.str_name()] =
                sumCounterValues(&stream_events_total_);
            root[protocol_errors_total_.str_name()] =
                sumCounterValues(&protocol_errors_total_);
            root[tcp_retransmissions_total_.str_name()] =
                sumCounterValues(&tcp_retransmissions_total_);

            // Gauges: aggregate across transport labels (total in-flight
            // attempts / total registered bytes). Per-transport breakdown is
            // via the Prometheus endpoint.
            root[inflight_attempts_.str_name()] =
                sumCounterValues(&inflight_attempts_);
            root[logical_requests_inflight_.str_name()] =
                sumCounterValues(&logical_requests_inflight_);
            root[registered_buffer_bytes_.str_name()] =
                sumCounterValues(&registered_buffer_bytes_);
            root[stream_queue_depth_.str_name()] =
                sumCounterValues(&stream_queue_depth_);
            root[stream_busy_workers_.str_name()] =
                sumCounterValues(&stream_busy_workers_);
            root[stream_admitted_tasks_.str_name()] =
                sumCounterValues(&stream_admitted_tasks_);
            root[stream_admitted_bytes_.str_name()] =
                sumCounterValues(&stream_admitted_bytes_);
            root[stream_connections_.str_name()] =
                sumCounterValues(&stream_connections_);

            // Histograms: sum bucket counts across all transport labels. The
            // templated helper also reads back the histogram's sum counter so
            // the JSON endpoint emits "sum" alongside "count" (and stays in
            // sync with the Prometheus endpoint).
            serializeHistogramToJson(root, read_latency_);
            serializeHistogramToJson(root, write_latency_);
            serializeHistogramToJson(root, read_size_);
            serializeHistogramToJson(root, write_size_);
            serializeHistogramToJson(root, deadline_mlu_);
            serializeHistogramToJson(root, stage_queue_wait_);
            serializeHistogramToJson(root, stage_dispatch_);
            serializeHistogramToJson(root, stage_transport_);
            serializeHistogramToJson(root, transport_attempt_latency_);
            serializeHistogramToJson(root, stream_attempt_latency_);
            serializeHistogramToJson(root, stream_queue_wait_);
            serializeHistogramToJson(root, tcp_rtt_us_);
            serializeHistogramToJson(root, tcp_congestion_window_segments_);

            root["tent_metrics_build_info"] = {
                {"version", TENT_BUILD_VERSION},
                {"commit", TENT_GIT_COMMIT},
            };
            root["tent_metrics_runtime_enabled"] = isEnabled() ? 1 : 0;
            root["tent_metrics_http_server_up"] =
                bound_http_port_.load(std::memory_order_relaxed) != 0 ? 1 : 0;
            root["tent_metrics_http_start_failures_total"] =
                http_start_failures_.load(std::memory_order_relaxed);

            nlohmann::json serialization_attempts;
            nlohmann::json serialization_failures;
            nlohmann::json last_success;
            for (size_t i = 0; i < kSerializationFormatCount; ++i) {
                const auto format = std::string(kSerializationFormatNames[i]);
                serialization_attempts[format] =
                    serialization_attempts_[i].load(std::memory_order_relaxed);
                serialization_failures[format] =
                    serialization_failures_[i].load(std::memory_order_relaxed);
                last_success[format] =
                    i == kJsonFormat
                        ? success_timestamp
                        : last_serialization_success_timestamp_seconds_[i].load(
                              std::memory_order_relaxed);
            }
            root["tent_metrics_serialization_attempts_total"] =
                std::move(serialization_attempts);
            root["tent_metrics_serialization_failures_total"] =
                std::move(serialization_failures);
            root["tent_metrics_last_success_timestamp_seconds"] =
                std::move(last_success);

            output = root.dump(2);  // Pretty print with 2-space indent
        });
}

std::string TentMetrics::getJsonMetrics() {
    if (!initialized_) return "{}";

    std::string result;
    if (!tryGetJsonMetrics(result)) {
        return R"({"error": "Failed to serialize metrics"})";
    }
    return result;
}

std::string TentMetrics::getSummaryString() {
    if (!initialized_) return "Metrics not initialized";

    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);

    // Aggregate across all transport labels — summary is intentionally a
    // single total line, not per-transport. Per-transport breakdown is via
    // Prometheus.
    double read_bytes = sumCounterValues(&read_bytes_total_);
    double write_bytes = sumCounterValues(&write_bytes_total_);
    double read_reqs = sumCounterValues(&read_requests_total_);
    double write_reqs = sumCounterValues(&write_requests_total_);
    double read_fails = sumCounterValues(&read_failures_total_);
    double write_fails = sumCounterValues(&write_failures_total_);
    double failovers = sumCounterValues(&failover_total_);

    // Format bytes in human-readable form
    auto formatBytes = [](double bytes) -> std::string {
        std::ostringstream s;
        s << std::fixed << std::setprecision(2);
        if (bytes >= 1e12)
            s << bytes / 1e12 << " TB";
        else if (bytes >= 1e9)
            s << bytes / 1e9 << " GB";
        else if (bytes >= 1e6)
            s << bytes / 1e6 << " MB";
        else if (bytes >= 1e3)
            s << bytes / 1e3 << " KB";
        else
            s << bytes << " B";
        return s.str();
    };

    oss << "Metrics HTTP: "
        << (bound_http_port_.load(std::memory_order_relaxed) != 0 ? "up"
                                                                  : "down")
        << " (start failures: "
        << http_start_failures_.load(std::memory_order_relaxed) << ") | "
        << "Read: " << formatBytes(read_bytes) << " ("
        << static_cast<uint64_t>(read_reqs) << " reqs, "
        << static_cast<uint64_t>(read_fails) << " fails) | "
        << "Write: " << formatBytes(write_bytes) << " ("
        << static_cast<uint64_t>(write_reqs) << " reqs, "
        << static_cast<uint64_t>(write_fails) << " fails) | "
        << "Failovers: " << static_cast<uint64_t>(failovers)
        << " | Quarantined batches: "
        << static_cast<uint64_t>(quarantined_batches_total_.value());

    return oss.str();
}

#else  // !TENT_METRICS_ENABLED

// Stub implementations when metrics are disabled at compile time
Status TentMetrics::initialize(const MetricsConfig& config) {
    // No backend exists in this build, so every configuration remains a
    // successful no-op; the mutex only preserves lifecycle thread safety.
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    config_ = config;
    initialized_.store(true, std::memory_order_release);
    LOG(INFO)
        << "TENT metrics disabled at compile time (TENT_METRICS_ENABLED=0)";
    return Status::OK();
}

void TentMetrics::shutdown() {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    initialized_.store(false, std::memory_order_release);
}

void TentMetrics::recordReadCompleted(TransportType, size_t, double) {}
void TentMetrics::recordWriteCompleted(TransportType, size_t, double) {}
void TentMetrics::recordReadFailed(TransportType) {}
void TentMetrics::recordWriteFailed(TransportType) {}
bool TentMetrics::recordLogicalRequestStarted(Request::OpCode) noexcept {
    return false;
}
void TentMetrics::recordLogicalRequestFinished(Request::OpCode,
                                               TransferStatusEnum) noexcept {}
void TentMetrics::recordTransportFailover(TransportType, TransportType) {}
bool TentMetrics::recordTransportAttemptStarted(TransportType,
                                                Request::OpCode) noexcept {
    return false;
}
void TentMetrics::recordTransportAttemptFinished(TransportType, Request::OpCode,
                                                 TransferStatusEnum,
                                                 double) noexcept {}
void TentMetrics::recordDeadlineMLU(TransportType, double) {}
void TentMetrics::recordDeadlineInfeasible(TransportType) {}
void TentMetrics::recordBatchQuarantined() {}
void TentMetrics::recordTaskFailure(TransportType, TaskFailureReason) {}
void TentMetrics::recordStreamEvent(TransportType, Request::OpCode, StreamEvent,
                                    int64_t) {}
void TentMetrics::recordStreamAttempt(TransportType, Request::OpCode,
                                      StreamOutcome, double) {}
void TentMetrics::recordStreamQueueWait(TransportType, Request::OpCode,
                                        double) {}
void TentMetrics::recordStreamQueueDepth(TransportType, int64_t) {}
void TentMetrics::recordStreamBusyWorkers(TransportType, int64_t) {}
void TentMetrics::recordStreamAdmission(TransportType, int64_t, int64_t) {}
void TentMetrics::recordStreamConnection(TransportType, StreamConnectionRole,
                                         int64_t) {}
void TentMetrics::recordProtocolError(TransportType, ProtocolErrorKind) {}
void TentMetrics::recordTcpSocketSample(TransportType, StreamConnectionRole,
                                        uint32_t, uint32_t, uint32_t) {}
void TentMetrics::recordInflightAttemptStarted(TransportType) {}
void TentMetrics::recordInflightAttemptFinished(TransportType) {}
void TentMetrics::recordRegisteredBufferBytes(TransportType, int64_t) {}
void TentMetrics::recordStageLatency(Stage, TransportType, double) {}
void TentMetrics::recordMnnvlEvent(MnnvlEvent) {}

std::string TentMetrics::getPrometheusMetrics() {
    return "# TENT metrics disabled at compile time\n";
}

std::string TentMetrics::getJsonMetrics() {
    return R"({"status": "disabled", "message": "TENT metrics disabled at compile time"})";
}

std::string TentMetrics::getSummaryString() {
    return "TENT metrics disabled at compile time";
}

#endif  // TENT_METRICS_ENABLED

}  // namespace mooncake::tent
