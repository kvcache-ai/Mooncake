// Copyright 2024 KVCache.AI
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

#include "transport/rdma_transport/worker_pool.h"

#ifdef WITH_METRICS
#include "rail_metrics.h"
#endif

#include <sys/epoll.h>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <functional>
#include <future>
#include <queue>
#include <thread>
#include <utility>

#include "config.h"
#include "memory_location.h"
#include "transport/rdma_transport/connect_pause_tracker.h"
#include "cq_timeout_diagnostic.h"
#include "transport/rdma_transport/rdma_batch_cache.h"
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
#include "adaptive_congestion_control_config.h"
#include "rdma_error_classifier.h"
#endif
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_dc_context.h"
#include "transport/rdma_transport/rdma_endpoint.h"
#include "transport/rdma_transport/rdma_transport.h"

// Experimental: Per-thread SegmentDesc & EndPoint Caches
// #define CONFIG_CACHE_SEGMENT_DESC
// #define CONFIG_CACHE_ENDPOINT

namespace mooncake {

#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
struct ClassicRdmaCongestionControl::RouteState {
    RouteState(adaptive_congestion_control::Config config, std::string path,
               const ClassicRdmaCongestionControl *owner)
        : owner(owner), peer_nic_path(std::move(path)), domain(config) {}

    const ClassicRdmaCongestionControl *const owner;
    const std::string peer_nic_path;
    adaptive_congestion_control::DomainState domain;
    std::atomic<RdmaEndPoint *> endpoint{nullptr};
    std::atomic<uint64_t> endpoint_generation{1};
    std::mutex endpoint_mutex;
};

namespace {

std::optional<size_t> congestionSliceId(Transport::Slice *slice) {
    if (!slice || !slice->task) return std::nullopt;
    return slice->rdma_congestion_control_slice_ordinal;
}

std::shared_ptr<adaptive_congestion_control::TaskCongestionObservation>
congestionObservation(Transport::TransferTask *task) {
    auto current = std::atomic_load_explicit(&task->congestion_observation,
                                             std::memory_order_acquire);
    if (!current) {
        auto created = std::make_shared<
            adaptive_congestion_control::TaskCongestionObservation>(
            __atomic_load_n(&task->slice_count, __ATOMIC_ACQUIRE));
        if (std::atomic_compare_exchange_strong_explicit(
                &task->congestion_observation, &current, created,
                std::memory_order_release, std::memory_order_acquire))
            current = std::move(created);
    }
    return current;
}

void resolveCongestion(Transport::Slice *slice) {
    if (slice) slice->rdma_congestion_control_window_episode = 0;
    if (!slice || !slice->task ||
        !slice->rdma_congestion_control_observed_blocked.load(
            std::memory_order_acquire) ||
        !slice->rdma_congestion_control_observed_blocked.exchange(
            false, std::memory_order_acq_rel))
        return;
    auto observation = std::atomic_load_explicit(
        &slice->task->congestion_observation, std::memory_order_acquire);
    if (!observation) return;
    auto slice_id = congestionSliceId(slice);
    if (slice_id) observation->resolve(*slice_id);
}

void stampEvidence(
    adaptive_congestion_control::TaskCongestionEvidence &evidence,
    Transport::Slice *slice, const std::string &path,
    TaskCongestionReason reason, adaptive_congestion_control::Mode mode) {
    evidence.reason = {true, reason};
    if (slice->interned_peer_nic_path && *slice->interned_peer_nic_path == path)
        evidence.interned_path = slice->interned_peer_nic_path;
    else
        evidence.path = path;
    evidence.observed_at_ns = {true,
                               static_cast<uint64_t>(getCurrentTimeInNano())};
    evidence.controller_mode = {
        true, mode == adaptive_congestion_control::Mode::kEnforce
                  ? TaskCongestionControllerMode::kEnforce
                  : TaskCongestionControllerMode::kObserve};
}

adaptive_congestion_control::TaskCongestionEvidence congestionEvidence(
    Transport::Slice *slice, const std::string &path,
    adaptive_congestion_control::Snapshot snapshot,
    TaskCongestionReason reason) {
    adaptive_congestion_control::TaskCongestionEvidence evidence;
    stampEvidence(evidence, slice, path, reason, snapshot.mode);
    evidence.controller_generation = {true, snapshot.generation};
    evidence.window_bytes = {true, snapshot.window_bytes};
    evidence.inflight_bytes = {true, snapshot.inflight_bytes};
    return evidence;
}

uint64_t windowEpisode(uint32_t generation, TaskCongestionFailureScope scope) {
    // All 32 generation bits and the selected domain fit without hashing.
    return ((uint64_t{generation} << 1) |
            (scope == TaskCongestionFailureScope::kDevice ? 1u : 0u)) +
           1;
}

void recordCongestion(
    Transport::Slice *slice, adaptive_congestion_control::Snapshot snapshot,
    const std::string &path, TaskCongestionReason reason,
    std::optional<TaskCongestionFailureScope> scope = std::nullopt) {
    auto slice_id = congestionSliceId(slice);
    if (!slice_id) return;
    uint64_t window_episode = 0;
    if (reason == TaskCongestionReason::kByteWindow && scope &&
        (*scope == TaskCongestionFailureScope::kDevice ||
         *scope == TaskCongestionFailureScope::kRoute)) {
        window_episode = windowEpisode(snapshot.generation, *scope);
    }
    slice->rdma_congestion_control_window_episode = 0;
    auto observation = congestionObservation(slice->task);
    auto evidence = congestionEvidence(slice, path, snapshot, reason);
    if (scope) evidence.failure_scope = {true, *scope};
    // Refresh the lazy publisher's extent and record under the same lock.
    if (observation->defer(
            *slice_id, std::move(evidence),
            __atomic_load_n(&slice->task->slice_count, __ATOMIC_ACQUIRE))) {
        slice->rdma_congestion_control_window_episode = window_episode;
        slice->rdma_congestion_control_observed_blocked.store(
            true, std::memory_order_release);
    }
}

void recordWindowCongestion(Transport::Slice *slice,
                            adaptive_congestion_control::DomainState &domain,
                            uint32_t generation, const std::string &path,
                            TaskCongestionFailureScope scope) {
    if (!slice || !slice->task ||
        slice->rdma_congestion_control_window_episode ==
            windowEpisode(generation, scope))
        return;
    const auto snapshot = adaptive_congestion_control::snapshot(domain);
    if (snapshot.generation != generation) return;
    recordCongestion(slice, snapshot, path, TaskCongestionReason::kByteWindow,
                     scope);
}

}  // namespace

ClassicRdmaCongestionControl::ClassicRdmaCongestionControl(
    adaptive_congestion_control::Config config)
    : config_(config),
      mode_(config.mode),
      device_(mode_ == adaptive_congestion_control::Mode::kOff
                  ? nullptr
                  : std::make_unique<adaptive_congestion_control::DomainState>(
                        config)) {}

ClassicRdmaCongestionControl::~ClassicRdmaCongestionControl() = default;

ClassicRdmaCongestionControl::RouteState *ClassicRdmaCongestionControl::route(
    const std::string &peer_nic_path) {
    std::lock_guard<std::mutex> lock(routes_mutex_);
    auto &entry = routes_[peer_nic_path];
    if (!entry) {
        entry = std::make_unique<RouteState>(config_, peer_nic_path, this);
    }
    return entry.get();
}

void ClassicRdmaCongestionControl::prepare(Transport::Slice *slice,
                                           const std::string &peer_nic_path) {
    if (!enabled()) return;
    auto *current_route =
        static_cast<RouteState *>(slice->rdma_congestion_control_route);
    if (current_route != nullptr && current_route->owner == this &&
        current_route->peer_nic_path == peer_nic_path) {
        return;
    }
    rebind(slice, route(peer_nic_path));
}

void ClassicRdmaCongestionControl::prepare(SliceList &slices,
                                           const std::string &peer_nic_path) {
    if (!enabled() || slices.empty()) return;
    auto *next_route = static_cast<RouteState *>(
        slices.front()->rdma_congestion_control_route);
    if (next_route == nullptr || next_route->owner != this ||
        next_route->peer_nic_path != peer_nic_path) {
        next_route = route(peer_nic_path);
    }
    for (auto *slice : slices) {
        rebind(slice, next_route);
    }
}

void ClassicRdmaCongestionControl::bindEndpoint(Transport::Slice *slice,
                                                RdmaEndPoint *endpoint) {
    auto *state =
        static_cast<RouteState *>(slice->rdma_congestion_control_route);
    if (state == nullptr) return;
    if (state->endpoint.load(std::memory_order_acquire) == endpoint) return;
    std::lock_guard<std::mutex> lock(state->endpoint_mutex);
    if (state->endpoint.load(std::memory_order_relaxed) == endpoint) return;
    uint64_t next =
        state->endpoint_generation.load(std::memory_order_relaxed) + 1;
    if (next == 0) next = 1;
    state->endpoint_generation.store(next, std::memory_order_release);
    state->endpoint.store(endpoint, std::memory_order_release);
}

void ClassicRdmaCongestionControl::retireEndpoint(
    const std::string &peer_nic_path, RdmaEndPoint *endpoint) {
    if (!enabled()) return;
    RouteState *state = nullptr;
    {
        std::lock_guard<std::mutex> lock(routes_mutex_);
        auto it = routes_.find(peer_nic_path);
        if (it == routes_.end()) return;
        state = it->second.get();
    }
    std::lock_guard<std::mutex> lock(state->endpoint_mutex);
    if (state->endpoint.load(std::memory_order_relaxed) != endpoint) return;
    uint64_t next =
        state->endpoint_generation.load(std::memory_order_relaxed) + 1;
    if (next == 0) next = 1;
    state->endpoint_generation.store(next, std::memory_order_release);
    state->endpoint.store(nullptr, std::memory_order_release);
}

size_t ClassicRdmaCongestionControl::gate(SliceList &queued) {
    if (!enabled() || queued.empty()) return queued.size();
    size_t admitted_count = 0;
    size_t cursor = 0;
    adaptive_congestion_control::AdmissionEvidence evidence;
    auto *first_route = static_cast<RouteState *>(
        queued.front()->rdma_congestion_control_route);
    bool coalesce = mode_ == adaptive_congestion_control::Mode::kEnforce &&
                    first_route != nullptr &&
                    adaptive_congestion_control::snapshot(first_route->domain)
                            .inflight_bytes != 0;
    while (cursor < queued.size()) {
        auto *slice = queued[cursor];
        auto *state =
            static_cast<RouteState *>(slice->rdma_congestion_control_route);
        if (state != first_route) coalesce = false;
        if (state == nullptr) {
            std::swap(queued[admitted_count++], queued[cursor++]);
            continue;
        }
        adaptive_congestion_control::PathHandle path{
            device_.get(), &state->domain,
            adaptive_congestion_control::generation(*device_),
            adaptive_congestion_control::generation(state->domain)};
        const auto decision = adaptive_congestion_control::tryAcquire(
            path, slice->length, slice->rdma_congestion_control_permit,
            &evidence);
        if (decision == adaptive_congestion_control::Decision::kAllow) {
            slice->rdma_congestion_control_endpoint =
                state->endpoint.load(std::memory_order_acquire);
            slice->rdma_congestion_control_endpoint_generation =
                state->endpoint_generation.load(std::memory_order_acquire);
            std::swap(queued[admitted_count++], queued[cursor++]);
        } else {
            if (evidence.reason ==
                adaptive_congestion_control::AdmissionReason::kWindow) {
                const bool device =
                    evidence.domain ==
                    adaptive_congestion_control::AdmissionDomain::kDevice;
                const auto selected_generation =
                    device ? path.device_generation : path.route_generation;
                recordWindowCongestion(
                    slice, device ? *device_ : state->domain,
                    selected_generation, state->peer_nic_path,
                    device ? TaskCongestionFailureScope::kDevice
                           : TaskCongestionFailureScope::kRoute);
            }
            // A generation race is retried on the owner queue. It is not
            // evidence that the legacy health gate considers the path failed.
            ++cursor;
        }
    }
    size_t retained = admitted_count;
    // Group an active route's partial replenishment; idle routes and fully
    // admitted tails always make progress.
    if (coalesce && admitted_count != queued.size()) {
        retained = 0;
        uint64_t bytes = 0;
        for (size_t i = 0; i < admitted_count; ++i) {
            bytes += std::min<uint64_t>(queued[i]->length,
                                        config_.min_window_bytes - bytes);
            if (bytes == config_.min_window_bytes ||
                (i + 1 < queued.size() &&
                 queued[i + 1]->length > config_.min_window_bytes - bytes)) {
                retained = i + 1;
                bytes = 0;
            }
        }
        for (size_t i = retained; i < admitted_count; ++i) {
            releaseUnposted(queued[i]);
            recordWindowCongestion(
                queued[i], first_route->domain,
                adaptive_congestion_control::generation(first_route->domain),
                first_route->peer_nic_path, TaskCongestionFailureScope::kRoute);
        }
    }
    for (size_t i = 0; i < retained; ++i) {
        if (queued[i]->rdma_congestion_control_route)
            resolveCongestion(queued[i]);
    }
    return retained;
}

void ClassicRdmaCongestionControl::observeUnavailable(
    Transport::Slice *slice, const std::string &peer_nic_path,
    TaskCongestionFailureScope scope, std::optional<uint64_t> retry_after_ns,
    TaskCongestionReason reason) {
    if (!enabled()) return;
    const auto slice_id = congestionSliceId(slice);
    if (!slice_id) return;
    slice->rdma_congestion_control_window_episode = 0;
    adaptive_congestion_control::TaskCongestionEvidence evidence;
    stampEvidence(evidence, slice, peer_nic_path, reason, mode_);
    evidence.failure_scope = {true, scope};
    if (retry_after_ns) evidence.retry_after_ns = {true, *retry_after_ns};
    auto observation = congestionObservation(slice->task);
    if (observation->avoid(
            *slice_id, std::move(evidence),
            __atomic_load_n(&slice->task->slice_count, __ATOMIC_ACQUIRE)))
        slice->rdma_congestion_control_observed_blocked.store(
            true, std::memory_order_release);
}
void ClassicRdmaCongestionControl::complete(Transport::Slice *slice,
                                            ibv_wc_status status,
                                            uint32_t vendor_error) {
    auto *state =
        static_cast<RouteState *>(slice->rdma_congestion_control_route);
    if (!slice->rdma_congestion_control_permit.active()) return;
    const bool current_endpoint =
        state != nullptr &&
        slice->rdma_congestion_control_endpoint ==
            state->endpoint.load(std::memory_order_acquire) &&
        slice->rdma_congestion_control_endpoint_generation ==
            state->endpoint_generation.load(std::memory_order_acquire);
    const auto result =
        current_endpoint
            ? adaptive_congestion_control::classifyCompletion(status,
                                                              vendor_error)
            : adaptive_congestion_control::Classification{
                  adaptive_congestion_control::OutcomeClass::kDerivedFlush,
                  adaptive_congestion_control::FailureScope::kOperation, false,
                  vendor_error};
    bool relevant_feedback =
        current_endpoint && status != IBV_WC_SUCCESS &&
        (result.outcome ==
             adaptive_congestion_control::OutcomeClass::kCongestion ||
         result.outcome ==
             adaptive_congestion_control::OutcomeClass::kReceiverPressure ||
         result.outcome ==
             adaptive_congestion_control::OutcomeClass::kRouteTimeout) &&
        adaptive_congestion_control::isCurrentGeneration(
            slice->rdma_congestion_control_permit);
    const auto device_before =
        relevant_feedback ? adaptive_congestion_control::generation(*device_)
                          : 0;
    const auto route_before =
        relevant_feedback
            ? adaptive_congestion_control::generation(state->domain)
            : 0;
    if (relevant_feedback)
        relevant_feedback = adaptive_congestion_control::isCurrentGeneration(
            slice->rdma_congestion_control_permit);
    const bool completed = adaptive_congestion_control::complete(
        slice->rdma_congestion_control_permit, result.outcome, result.scope);
    if (completed && relevant_feedback &&
        slice->rdma_congestion_control_endpoint ==
            state->endpoint.load(std::memory_order_acquire) &&
        slice->rdma_congestion_control_endpoint_generation ==
            state->endpoint_generation.load(std::memory_order_acquire)) {
        const auto route_after =
            adaptive_congestion_control::snapshot(state->domain);
        const auto device_after =
            adaptive_congestion_control::generation(*device_);
        if (route_before == route_after.generation &&
            device_before == device_after) {
            TaskCongestionReason reason =
                TaskCongestionReason::kCongestionFeedback;
            if (result.outcome ==
                adaptive_congestion_control::OutcomeClass::kReceiverPressure)
                reason = TaskCongestionReason::kReceiverPressure;
            else if (result.outcome ==
                     adaptive_congestion_control::OutcomeClass::kRouteTimeout)
                reason = TaskCongestionReason::kRouteTimeout;
            recordCongestion(
                slice, route_after, state->peer_nic_path, reason,
                static_cast<TaskCongestionFailureScope>(result.scope));
        }
    }
}

void ClassicRdmaCongestionControl::releaseUnposted(Transport::Slice *slice) {
    if (!slice->rdma_congestion_control_permit.active()) return;
    adaptive_congestion_control::complete(
        slice->rdma_congestion_control_permit,
        adaptive_congestion_control::OutcomeClass::kDerivedFlush,
        adaptive_congestion_control::FailureScope::kOperation);
}

void ClassicRdmaCongestionControl::tick(uint64_t now_ns) {
    if (!enabled()) return;
    adaptive_congestion_control::controlTick(*device_, now_ns);

    std::lock_guard<std::mutex> lock(routes_mutex_);
    for (auto &entry : routes_) {
        auto &state = *entry.second;
        adaptive_congestion_control::controlTick(state.domain, now_ns);
    }
}

void ClassicRdmaCongestionControl::resetDevice() {
    if (!enabled()) return;
    const uint32_t generation =
        adaptive_congestion_control::generation(*device_) + 1;
    adaptive_congestion_control::resetGeneration(*device_, generation);
}

static adaptive_congestion_control::Config
loadClassicCongestionControlConfig() {
    auto result = adaptive_congestion_control::loadConfigFromEnvironment();
    if (result.valid) return result.config;

    static std::once_flag warning_once;
    std::call_once(warning_once, [&] {
        LOG(ERROR) << "Invalid adaptive congestion-control setting: "
                   << result.error << "; classic RDMA enforcement disabled";
    });
    return adaptive_congestion_control::Config{};
}
#endif

static std::string resolveBufferLocation(
    const TransferMetadata::BufferDesc &buffer, uint64_t offset) {
    std::string location = buffer.name;
    SegmentsLocationInfo seg_info;
    if (parseSegmentsLocation(buffer.name, seg_info)) {
        location = resolveSegmentsLocation(seg_info, buffer.length,
                                           offset - buffer.addr);
    }
    return location;
}

static const std::string &sourceLocationOrUnknown(Transport::Slice *slice) {
    static const std::string kUnknown = "<unknown>";
    return slice->source_location.empty() ? kUnknown : slice->source_location;
}

struct ActiveEndpointSetupResult {
    int ret = 0;
    bool endpoint_current = false;
    bool pending = false;
};

static bool isHandshakeRpcFailure(int ret) {
    return ret == ERR_SOCKET || ret == ERR_DNS || ret == ERR_MALFORMED_JSON;
}

// Shared by all local RNICs; pruned alongside the existing connection pauses.
static ConnectPauseTracker active_endpoint_connect_pause(getCurrentTimeInNano);

// Host part of a handshake server name ("host:port" -> "host"), stripped the
// same way as normalizeNicPath(). Engines on one machine share the host and
// differ only in their handshake port.
static std::string setupHostOf(const std::string &server) {
    const size_t colon = server.rfind(':');
    return colon == std::string::npos ? server : server.substr(0, colon);
}

class ActiveEndpointSetupExecutor {
   public:
    explicit ActiveEndpointSetupExecutor(size_t thread_count) : running_(true) {
        workers_.reserve(thread_count);
        for (size_t i = 0; i < thread_count; ++i) {
            workers_.emplace_back([this] { run(); });
        }
    }

    ~ActiveEndpointSetupExecutor() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            running_ = false;
        }
        cv_.notify_all();
        for (auto &worker : workers_) {
            if (worker.joinable()) worker.join();
        }
    }

    std::future<int> submit(const std::shared_ptr<RdmaEndPoint> &endpoint) {
        const auto server = getServerNameFromNicPath(endpoint->peerNicPath());
        return submit(
            server, [endpoint] { return endpoint->setupConnectionsByActive(); },
            ERR_SOCKET);
    }

    std::future<int> submit(const std::string &server,
                            std::function<int()> operation,
                            int exception_error) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_ || active_endpoint_connect_pause.isPaused(server)) {
            std::promise<int> rejected;
            rejected.set_value(ERR_SOCKET);
            return rejected.get_future();
        }
        // One RPC per server; an invalid future defers admission without
        // queuing.
        if (in_flight_.size() >= workers_.size() || in_flight_.count(server) ||
            !hostAdmits(server))
            return {};
        std::packaged_task<int()> task([this, operation = std::move(operation),
                                        server, exception_error]() mutable {
            // Release captured resources before the future becomes ready.
            auto owned_operation = std::move(operation);
            int ret;
            try {
                ret = owned_operation();
            } catch (...) {
                complete(server, exception_error);
                throw;
            }
            complete(server, ret);
            return ret;
        });
        auto future = task.get_future();
        in_flight_.emplace(server, std::chrono::steady_clock::now());
        try {
            tasks_.emplace(std::move(task));
        } catch (...) {
            in_flight_.erase(server);
            throw;
        }
        cv_.notify_one();
        return future;
    }

   private:
    // Engines on one machine are separate servers, so without a host limit
    // one hung machine (process stopped, kernel still accepting TCP) can hold
    // every slot for the full handshake read timeout and starve new
    // connections to healthy hosts. A host may hold at most half of the
    // slots. Once every RPC it holds has been running longer than
    // kStalledRpcThreshold, it may also use one extra slot, so that healthy
    // engines on a partially hung machine are still reached one at a time.
    // Caller holds mutex_.
    bool hostAdmits(const std::string &server) const {
        constexpr auto kStalledRpcThreshold = std::chrono::seconds(1);
        const size_t limit = std::max<size_t>(1, workers_.size() / 2);
        const auto host = setupHostOf(server);
        const auto now = std::chrono::steady_clock::now();
        size_t held = 0, recent = 0;
        for (const auto &[in_flight_server, started] : in_flight_) {
            if (setupHostOf(in_flight_server) != host) continue;
            ++held;
            if (now - started < kStalledRpcThreshold) ++recent;
        }
        return held < limit || (held == limit && recent == 0);
    }

    void complete(const std::string &server, int ret) {
        std::lock_guard<std::mutex> lock(mutex_);
        in_flight_.erase(server);
        const auto &config = globalConfig();
        if (isHandshakeRpcFailure(ret) && config.conn_pause_ttl_ms > 0) {
            const std::chrono::nanoseconds pause =
                std::chrono::milliseconds(config.conn_pause_ttl_ms);
            active_endpoint_connect_pause.pauseFor(server, pause.count());
        }
    }

    void run() {
        while (true) {
            std::packaged_task<int()> task;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                cv_.wait(lock, [this] { return !running_ || !tasks_.empty(); });
                if (!running_ && tasks_.empty()) return;
                task = std::move(tasks_.front());
                tasks_.pop();
            }
            task();
        }
    }

    std::vector<std::thread> workers_;
    std::queue<std::packaged_task<int()>> tasks_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool running_;
    // Server -> submit time of its in-flight RPC.
    std::unordered_map<std::string, std::chrono::steady_clock::time_point>
        in_flight_;
};

static ActiveEndpointSetupExecutor &activeEndpointSetupExecutor() {
    constexpr size_t kActiveEndpointSetupThreadCount = 8;
    static ActiveEndpointSetupExecutor executor(
        kActiveEndpointSetupThreadCount);
    return executor;
}

static int consumeRpcResult(std::future<int> &result) {
    try {
        return result.get();
    } catch (const std::exception &ex) {
        LOG(ERROR) << "Worker: Background peer RPC threw: " << ex.what();
    } catch (...) {
        LOG(ERROR) << "Worker: Background peer RPC threw an unknown exception";
    }
    return ERR_ENDPOINT;
}

static ActiveEndpointSetupResult setupEndpointByActiveOutsideLifecycleGate(
    RdmaContext &context, const std::string &peer_nic_path,
    const std::shared_ptr<RdmaEndPoint> &endpoint,
    std::unique_lock<std::mutex> &endpoint_lifecycle_lock,
    std::future<int> &setup_future,
    const std::function<int()> &drain_cq_while_waiting) {
    const bool had_lifecycle_gate = endpoint_lifecycle_lock.owns_lock();
    if (had_lifecycle_gate) endpoint_lifecycle_lock.unlock();

    // A pending RPC must not hold up this worker's other peers or CQ polling.
    int ret = ERR_ENDPOINT;
    try {
        if (!setup_future.valid())
            setup_future = activeEndpointSetupExecutor().submit(endpoint);
        if (!setup_future.valid() ||
            setup_future.wait_for(std::chrono::milliseconds(0)) !=
                std::future_status::ready) {
            drain_cq_while_waiting();
            if (!setup_future.valid() ||
                setup_future.wait_for(std::chrono::milliseconds(0)) !=
                    std::future_status::ready) {
                if (had_lifecycle_gate) endpoint_lifecycle_lock.lock();
                return {0, false, true};
            }
        }
        ret = setup_future.get();
    } catch (const std::exception &ex) {
        LOG(ERROR) << "Worker: Active endpoint setup threw: " << ex.what();
    } catch (...) {
        LOG(ERROR)
            << "Worker: Active endpoint setup threw an unknown exception";
    }

    if (had_lifecycle_gate) endpoint_lifecycle_lock.lock();
    auto current_endpoint = context.findEndpoint(peer_nic_path);
    return {ret, current_endpoint.get() == endpoint.get() &&
                     endpoint->active() && !endpoint->retired()};
}

static int selectPeerDevice(RdmaTransport::SegmentDesc *peer_segment_desc,
                            uint64_t offset, size_t length,
                            const std::string &local_hca, int &buffer_id,
                            int &device_id, int retry_count = 0,
                            int hint_buffer_id = -1, int hint_device_id = -1) {
    const auto &config = globalConfig();
    int ret = 0;
    if (config.enable_hca_peer_affinity) {
        ret = RdmaTransport::selectDeviceByLocalHca(
            peer_segment_desc, offset, length, local_hca, buffer_id, device_id,
            retry_count, hint_buffer_id, hint_device_id);
    } else {
        auto hint = config.enable_dest_device_affinity
                        ? std::string_view(local_hca)
                        : std::string_view();
        ret = RdmaTransport::selectDevice(
            peer_segment_desc, offset, length, hint, buffer_id, device_id,
            retry_count, hint_buffer_id, hint_device_id);
    }
    if (ret) return ret;

    if (buffer_id < 0 ||
        static_cast<size_t>(buffer_id) >= peer_segment_desc->buffers.size() ||
        !RdmaTransport::hasValidRkey(peer_segment_desc,
                                     peer_segment_desc->buffers[buffer_id],
                                     device_id)) {
        LOG(ERROR) << "[RDMA] No rkey for MR access: seg="
                   << (peer_segment_desc ? peer_segment_desc->name : "null")
                   << " addr=" << (void *)offset << " len=" << length;
        return ERR_ADDRESS_NOT_REGISTERED;
    }

    // device_id comes from the peer-supplied topology, whose HCA list is
    // independent of the peer 'devices' array, so bound it against that array
    // too before the devices[device_id] accesses below. decodeSegmentDesc()
    // now rejects a descriptor whose key count and device count disagree, which
    // makes this check redundant for descriptors that arrived through the
    // metadata path; it is kept as a local bound on the value actually used.
    if (static_cast<size_t>(device_id) >= peer_segment_desc->devices.size()) {
        LOG(ERROR) << "[RDMA] Peer device index out of range: seg="
                   << peer_segment_desc->name << " device_id=" << device_id
                   << " devices=" << peer_segment_desc->devices.size();
        return ERR_ADDRESS_NOT_REGISTERED;
    }
    return 0;
}

WorkerPool::WorkerPool(RdmaContext &context, int numa_socket_id)
    : context_(context),
      numa_socket_id_(numa_socket_id),
      worker_count_(context.transferWorkerCount()),
      workers_running_(true),
      parked_worker_count_(0),
      redispatch_counter_(0),
      worker_slice_queue_(worker_count_),
      worker_slice_queue_lock_(worker_count_),
      submitted_slice_count_(0),
      processed_slice_count_(0)
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
      ,
      adaptive_congestion_control_(loadClassicCongestionControlConfig())
#endif
{
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
    context_.engine().recordClassicCongestionControlMode(
        adaptive_congestion_control_.mode());
#endif
    collective_slice_queue_.resize(worker_count_);
    collective_slice_cancel_epoch_.assign(worker_count_, 0);
    pending_setups_.resize(worker_count_);
    pending_redispatch_.resize(worker_count_);
    for (int i = 0; i < worker_count_; ++i)
        worker_thread_.emplace_back(
            std::thread(std::bind(&WorkerPool::transferWorker, this, i)));
    worker_thread_.emplace_back(
        std::thread(std::bind(&WorkerPool::monitorWorker, this)));
}

int WorkerPool::postingThreadForPeer(const std::string &peer_nic_path) const {
    return context_.postingThreadForPeer(peer_nic_path);
}

int WorkerPool::cqIndexForPostingThread(int thread_id) const {
    return context_.cqIndexForPostingThread(thread_id);
}

void WorkerPool::enqueueSlicesToOwner(int owner_thread,
                                      const SliceList &slices) {
    if (slices.empty()) return;
    std::lock_guard<std::mutex> lock(worker_slice_queue_lock_[owner_thread]);
    auto &queues = worker_slice_queue_[owner_thread];
    auto it = slices.begin();
    const auto end = slices.end();
    while (it != end) {
        const std::string *run_path = &(*it)->peerNicPath();
        auto run_end = it + 1;
        while (run_end != end) {
            const std::string *next_path = &(*run_end)->peerNicPath();
            if (next_path != run_path && *next_path != *run_path) break;
            ++run_end;
        }
        auto &dst = queues[*run_path];
        dst.insert(dst.end(), it, run_end);
        it = run_end;
    }
}

void WorkerPool::enqueueSliceToOwner(Transport::Slice *slice) {
    const int owner_thread = postingThreadForPeer(slice->peerNicPath());
    if (owner_thread < 0 || owner_thread >= worker_count_) {
        LOG(ERROR) << "Invalid RDMA worker owner " << owner_thread
                   << " for peer " << slice->peerNicPath();
        slice->markFailed();
        processed_slice_count_.fetch_add(1);
        return;
    }
    {
        std::lock_guard<std::mutex> lock(
            worker_slice_queue_lock_[owner_thread]);
        worker_slice_queue_[owner_thread][slice->peerNicPath()].push_back(
            slice);
    }
}

WorkerPool::~WorkerPool() {
    if (workers_running_) {
        cond_var_.notify_all();
        workers_running_.store(false);
        for (auto &entry : worker_thread_) entry.join();
    }
    // The RPC holds an endpoint referencing this context's verbs resources.
    for (auto &owner : pending_setups_)
        for (auto &entry : owner)
            if (entry.second.result.valid()) entry.second.result.wait();
    for (auto &owner : pending_redispatch_)
        for (auto &entry : owner)
            if (entry.second.result.valid()) entry.second.result.wait();
}

int WorkerPool::submitPostSend(
    const std::vector<Transport::Slice *> &slice_list,
    LastPeerDevice *last_peer) {
#ifdef CONFIG_CACHE_SEGMENT_DESC
    thread_local uint64_t tl_last_cache_ts = getCurrentTimeInNano();
    thread_local std::unordered_map<SegmentID,
                                    std::shared_ptr<RdmaTransport::SegmentDesc>>
        segment_desc_map;
    uint64_t current_ts = getCurrentTimeInNano();

    if (current_ts - tl_last_cache_ts > 1000000000) {
        segment_desc_map.clear();
        tl_last_cache_ts = current_ts;
    }

    SegmentID pre_last_target_id = static_cast<SegmentID>(-1);
    for (auto &slice : slice_list) {
        auto target_id = slice->target_id;
        if (target_id == pre_last_target_id) continue;
        pre_last_target_id = target_id;
        if (!segment_desc_map.count(target_id)) {
            segment_desc_map[target_id] =
                context_.engine().meta()->getSegmentDescByID(target_id);
            if (!segment_desc_map[target_id]) {
                segment_desc_map.clear();
                LOG(ERROR) << "Cannot get target segment description #"
                           << target_id;
                return ERR_INVALID_ARGUMENT;
            }
        }
    }
#else
    std::unordered_map<SegmentID, std::shared_ptr<RdmaTransport::SegmentDesc>>
        segment_desc_map;
#endif  // CONFIG_CACHE_SEGMENT_DESC

    SliceList prepared_slice_list;
    prepared_slice_list.reserve(slice_list.size());
    uint64_t submitted_slice_count = 0;
    thread_local std::unordered_map<int, uint64_t> failed_target_ids;
    BatchRdmaDeviceCache peer_device_cache;
    int last_buffer_id = -1;
    int last_device_id = -1;
    SegmentID last_target_id = static_cast<SegmentID>(-1);
    std::shared_ptr<RdmaTransport::SegmentDesc> *last_peer_desc_slot = nullptr;
    for (auto &slice : slice_list) {
        if (!failed_target_ids.empty()) {
            auto failed_it = failed_target_ids.find(slice->target_id);
            if (failed_it != failed_target_ids.end()) {
                if (getCurrentTimeInNano() - failed_it->second < 100000000ull) {
                    slice->markFailed();
                    continue;
                } else {
                    failed_target_ids.erase(failed_it);
                }
            }
        }
        int buffer_id, device_id;
        if (!last_peer_desc_slot || slice->target_id != last_target_id) {
            auto it = segment_desc_map.find(slice->target_id);
            if (it == segment_desc_map.end()) {
                it = segment_desc_map
                         .emplace(slice->target_id,
                                  context_.engine().meta()->getSegmentDescByID(
                                      slice->target_id))
                         .first;
            }
            last_peer_desc_slot = &it->second;
            last_buffer_id = -1;
            last_device_id = -1;
            if (last_peer && last_peer->target_id == slice->target_id) {
                last_buffer_id = last_peer->buffer_id;
                last_device_id = last_peer->device_id;
            }
            last_target_id = slice->target_id;
        }
        auto &peer_segment_desc = *last_peer_desc_slot;
        if (peer_device_cache.select(
                peer_segment_desc, slice->rdma.dest_addr, slice->length,
                buffer_id, device_id, [&] {
                    return selectPeerDevice(
                        peer_segment_desc.get(), slice->rdma.dest_addr,
                        slice->length, context_.deviceName(), buffer_id,
                        device_id, 0, last_buffer_id, last_device_id);
                })) {
            peer_segment_desc = context_.engine().meta()->getSegmentDescByID(
                slice->target_id, true);
            if (!peer_segment_desc) {
                LOG(ERROR) << "Cannot reload target segment #"
                           << slice->target_id;
                slice->markFailed();
                failed_target_ids[slice->target_id] = getCurrentTimeInNano();
                continue;
            }
            last_buffer_id = -1;
            last_device_id = -1;

            if (selectPeerDevice(peer_segment_desc.get(), slice->rdma.dest_addr,
                                 slice->length, context_.deviceName(),
                                 buffer_id, device_id, 0, last_buffer_id,
                                 last_device_id)) {
                slice->markFailed();
                failed_target_ids[slice->target_id] = getCurrentTimeInNano();
                context_.engine().meta()->dumpMetadataContent(
                    peer_segment_desc, slice->rdma.dest_addr, slice->length);
                continue;
            }
        }
        last_buffer_id = buffer_id;
        last_device_id = device_id;
        if (!peer_segment_desc) {
            slice->markFailed();
            continue;
        }
        slice->rdma.dest_rkey =
            peer_segment_desc->buffers[buffer_id].rkey[device_id];
        const std::string *peer_nic_path =
            &peer_segment_desc->internedNicPath(static_cast<size_t>(device_id));

        // If selected rail is paused, try alternative devices
        if (!isRailAvailable(*peer_nic_path)) {
            bool found = false;
            const auto &peer_buffer = peer_segment_desc->buffers[buffer_id];
            for (size_t alt_dev_id = 0;
                 alt_dev_id < peer_segment_desc->devices.size(); ++alt_dev_id) {
                if (alt_dev_id == (size_t)device_id ||
                    !RdmaTransport::hasValidRkey(
                        peer_segment_desc.get(), peer_buffer,
                        static_cast<int>(alt_dev_id))) {
                    continue;
                }
                const auto &alt_path =
                    peer_segment_desc->internedNicPath(alt_dev_id);
                if (isRailAvailable(alt_path)) {
                    device_id = static_cast<int>(alt_dev_id);
                    last_device_id = device_id;
                    slice->rdma.dest_rkey =
                        peer_segment_desc->buffers[buffer_id].rkey[device_id];
                    peer_nic_path = &alt_path;
                    peer_device_cache.invalidate();
                    found = true;
                    break;
                }
            }
            if (!found) {
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
                adaptive_congestion_control_.observeUnavailable(
                    slice, *peer_nic_path, TaskCongestionFailureScope::kRoute,
                    std::nullopt, TaskCongestionReason::kNoUsablePath);
#endif
                slice->markFailed();  // All rails unavailable
                continue;
            }
        }

        slice->interned_peer_nic_path = peer_nic_path;
        if (globalConfig().log_rdma_slice_affinity) {
            VLOG(1) << "RDMA slice affinity: source_location="
                    << sourceLocationOrUnknown(slice) << ", target_location="
                    << resolveBufferLocation(
                           peer_segment_desc->buffers[buffer_id],
                           slice->rdma.dest_addr)
                    << ", local_device_name=" << context_.deviceName()
                    << ", peer_device_name="
                    << peer_segment_desc->devices[device_id].name
                    << ", target_id=" << slice->target_id
                    << ", source_addr=" << slice->source_addr << ", dest_addr="
                    << reinterpret_cast<void *>(slice->rdma.dest_addr)
                    << ", length=" << slice->length;
        }
        prepared_slice_list.push_back(slice);
        submitted_slice_count++;
    }

    if (last_peer && last_peer_desc_slot)
        *last_peer = {last_target_id, last_buffer_id, last_device_id};

    enqueuePreparedSlices(prepared_slice_list, submitted_slice_count);

    return 0;
}

void WorkerPool::enqueuePreparedSlices(const SliceList &slice_list,
                                       uint64_t submitted_slice_count) {
    if (!slice_list.empty()) {
        // Fast path: most batches target one peer NIC (one owner worker).
        // Cache owner lookup by interned path pointer to avoid rehashing the
        // peer NIC string on every slice and skip intermediate vector copies.
        const std::string *last_path = &slice_list[0]->peerNicPath();
        int last_owner = postingThreadForPeer(*last_path);
        bool single_owner = (last_owner >= 0 && last_owner < worker_count_);
        if (single_owner) {
            for (size_t i = 1; i < slice_list.size(); ++i) {
                const std::string *path = &slice_list[i]->peerNicPath();
                if (path == last_path) continue;
                int owner = postingThreadForPeer(*path);
                if (owner != last_owner) {
                    single_owner = false;
                    break;
                }
                last_path = path;
            }
        }
        if (single_owner) {
            enqueueSlicesToOwner(last_owner, slice_list);
        } else {
            std::vector<SliceList> by_owner(static_cast<size_t>(worker_count_));
            const std::string *cached_path = nullptr;
            int cached_owner = -1;
            for (auto *slice : slice_list) {
                const std::string *path = &slice->peerNicPath();
                int owner_thread = cached_owner;
                if (path != cached_path) {
                    owner_thread = postingThreadForPeer(*path);
                    cached_path = path;
                    cached_owner = owner_thread;
                }
                if (owner_thread < 0 || owner_thread >= worker_count_) {
                    LOG(ERROR) << "Invalid RDMA worker owner " << owner_thread
                               << " for peer " << *path;
                    slice->markFailed();
                    processed_slice_count_.fetch_add(1);
                    continue;
                }
                by_owner[static_cast<size_t>(owner_thread)].push_back(slice);
            }
            for (int owner_thread = 0; owner_thread < worker_count_;
                 ++owner_thread) {
                enqueueSlicesToOwner(
                    owner_thread, by_owner[static_cast<size_t>(owner_thread)]);
            }
        }
    }

    submitted_slice_count_.fetch_add(submitted_slice_count);
    if (submitted_slice_count &&
        parked_worker_count_.load(std::memory_order_acquire) > 0) {
        std::lock_guard<std::mutex> lock(cond_mutex_);
        cond_var_.notify_all();
    }
}

int WorkerPool::submitPreparedPostSend(
    const std::vector<Transport::Slice *> &slice_list) {
    // Called by a different local RNIC's worker during local failover. The
    // slice already carries the chosen peer_nic_path and refreshed local lkey,
    // so enqueue it directly instead of running remote-path selection again.
    SliceList prepared_slice_list;
    uint64_t submitted_slice_count = 0;

    for (auto &slice : slice_list) {
        if (slice->peerNicPath().empty()) {
            slice->markFailed();
            continue;
        }
        prepared_slice_list.push_back(slice);
        submitted_slice_count++;
    }

    enqueuePreparedSlices(prepared_slice_list, submitted_slice_count);

    return 0;
}

bool WorkerPool::markLocalContextFailure() {
    std::lock_guard<std::mutex> lock(context_state_lock_);
    // Fatal events and an already-tripped breaker leave the context inactive.
    // Ignore late CQEs in either state so they cannot arm a new TTL after a
    // fatal event took ownership of recovery.
    if (!context_.active()) return false;

    int failure_count =
        context_failure_count_.fetch_add(1, std::memory_order_relaxed) + 1;
    if (failure_count < kLocalCompletionFailureThreshold) return false;

    context_.set_active(false);
    breaker_reactivate_after_ns_ =
        static_cast<uint64_t>(getCurrentTimeInNano()) +
        static_cast<uint64_t>(globalConfig().context_pause_ttl_ms) * 1000000ull;
    LOG(WARNING) << "Context breaker tripped: context " << context_.deviceName()
                 << " pausing after " << failure_count
                 << " consecutive local completion-failure batches, "
                 << "pause_ttl_ms=" << globalConfig().context_pause_ttl_ms;
    return true;
}

void WorkerPool::markContextSuccess() {
    if (context_failure_count_.load(std::memory_order_relaxed) == 0) return;
    std::lock_guard<std::mutex> lock(context_state_lock_);
    if (breaker_reactivate_after_ns_ == 0)
        context_failure_count_.store(0, std::memory_order_relaxed);
}

bool WorkerPool::tryReactivateContext(uint64_t now_ns) {
    std::lock_guard<std::mutex> lock(context_state_lock_);
    if (dct_recovery_pending_.load(std::memory_order_acquire) ||
        breaker_reactivate_after_ns_ == 0 ||
        now_ns < breaker_reactivate_after_ns_ ||
        recovery_activate_after_ns_.load(std::memory_order_relaxed) != 0) {
        return false;
    }
    breaker_reactivate_after_ns_ = 0;
    context_failure_count_.store(0, std::memory_order_relaxed);
    context_disabling_event_.store(-1, std::memory_order_relaxed);
    context_.set_active(true);
    return true;
}

void WorkerPool::maybeReactivateContext() {
    if (tryReactivateContext(static_cast<uint64_t>(getCurrentTimeInNano()))) {
        refreshPublishedLocalTopology();
        LOG(INFO) << "Context breaker pause expired: context "
                  << context_.deviceName()
                  << " reactivating (half-open, streak reset)";
    }
}

void WorkerPool::resetContextBreaker(bool context_active) {
    std::lock_guard<std::mutex> lock(context_state_lock_);
    breaker_reactivate_after_ns_ = 0;
    context_failure_count_.store(0, std::memory_order_relaxed);
    if (context_active)
        context_disabling_event_.store(-1, std::memory_order_relaxed);
    context_.set_active(context_active);
}

void WorkerPool::pauseContextForDctRecovery() {
    {
        std::lock_guard<std::mutex> lock(context_state_lock_);
        dct_recovery_pending_.store(true, std::memory_order_release);
        breaker_reactivate_after_ns_ = 0;
        context_failure_count_.store(0, std::memory_order_relaxed);
        context_.set_active(false);
    }
    refreshPublishedLocalTopology();
    LOG(WARNING) << "Worker: Context " << context_.deviceName()
                 << " marked unavailable until recovered DCT descriptor "
                    "publication succeeds";
}

void WorkerPool::maybeRecoverLocalDct(uint64_t now_ns) {
    if (!context_.dcEnabled() ||
        !dct_recovery_pending_.load(std::memory_order_acquire)) {
        return;
    }
    const auto status = context_.dcContext()->processPendingDctRecovery(now_ns);
    if (status != DctRecoveryStatus::kRecovered &&
        status != DctRecoveryStatus::kIdle) {
        return;
    }

    bool reactivated = false;
    {
        std::lock_guard<std::mutex> lock(context_state_lock_);
        dct_recovery_pending_.store(false, std::memory_order_release);
        if (context_disabling_event_.load(std::memory_order_relaxed) == -1 &&
            recovery_activate_after_ns_.load(std::memory_order_relaxed) == 0 &&
            breaker_reactivate_after_ns_ == 0) {
            context_.set_active(true);
            reactivated = true;
        }
    }
    if (reactivated) {
        refreshPublishedLocalTopology();
        LOG(INFO) << "Worker: Context " << context_.deviceName()
                  << " reactivated after publishing recovered DCT metadata";
    }
}

void WorkerPool::trackPostedSlices(
    const std::vector<Transport::Slice *> &slice_list, size_t first,
    size_t count) {
    if (!globalConfig().track_rdma_posted_slices) return;

    std::lock_guard<std::mutex> lock(posted_slices_mutex_);
    for (size_t i = first; i < first + count; ++i)
        posted_slices_.insert(slice_list[i]);
}

void WorkerPool::untrackPostedSlices(
    const std::vector<Transport::Slice *> &slice_list, size_t first,
    size_t count) {
    if (!globalConfig().track_rdma_posted_slices) return;

    std::lock_guard<std::mutex> lock(posted_slices_mutex_);
    for (size_t i = first; i < first + count; ++i)
        posted_slices_.erase(slice_list[i]);
}

void WorkerPool::performPostSend(int thread_id) {
    auto &local_slice_queue = collective_slice_queue_[thread_id];
    auto &pending_setups = pending_setups_[thread_id];
    std::unordered_map<std::string, SliceList> incoming;
    std::chrono::steady_clock::time_point incoming_cutoff;
    {
        std::lock_guard<std::mutex> lock(worker_slice_queue_lock_[thread_id]);
        incoming.swap(worker_slice_queue_[thread_id]);
        incoming_cutoff = std::chrono::steady_clock::now();
    }

    // Process the old batch before merging submissions taken above. No slice
    // submitted after an admission deadline may inherit that expired deadline.
    for (auto it = pending_setups.begin(); it != pending_setups.end();) {
        auto queued = local_slice_queue.find(it->first);
        const bool idle =
            queued == local_slice_queue.end() || queued->second.empty();
        auto &setup = it->second;
        if (!setup.result.valid() &&
            (idle || incoming_cutoff >= setup.deadline)) {
            auto gate = context_.lockEndpointLifecycle(it->first);
            auto endpoint = context_.findEndpoint(it->first);
            if (!idle && (!endpoint || !endpoint->connected())) {
                for (auto *slice : queued->second) slice->markFailed();
                processed_slice_count_.fetch_add(queued->second.size());
                queued->second.clear();
            }
            it = pending_setups.erase(it);
            continue;
        }
        if (idle && setup.result.valid() &&
            setup.result.wait_for(std::chrono::milliseconds(0)) ==
                std::future_status::ready) {
            const int ret = consumeRpcResult(setup.result);
            if (ret && !isHandshakeRpcFailure(ret)) {
                auto gate = context_.lockEndpointLifecycle(it->first);
                auto current = context_.findEndpoint(it->first);
                if (current && current.get() == setup.endpoint.get() &&
                    !current->retired()) {
                    // No old slices remain to select an alternate rail. Count
                    // the failure without forcing a pause on a single rail.
                    markRailFailed(it->first);
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
                    adaptive_congestion_control_.retireEndpoint(it->first,
                                                                current.get());
#endif
                    context_.deleteEndpointByPtr(current.get());
                }
            }
            it = pending_setups.erase(it);
            continue;
        }
        ++it;
    }
    if (!incoming.empty()) {
        // Acquire cancel_epoch so any batch already counted in it is visible
        // to failCancelledSlices() below.
        (void)Transport::BatchDesc::cancelEpoch();
        for (auto &entry : incoming) {
            if (entry.second.empty()) continue;
            failCancelledSlices(entry.second);
            if (entry.second.empty()) continue;
            auto &local_entry = local_slice_queue[entry.first];
            if (local_entry.empty()) {
                local_entry.swap(entry.second);
            } else {
                local_entry.insert(local_entry.end(), entry.second.begin(),
                                   entry.second.end());
            }
        }
    }
    performPendingRedispatch(thread_id);

    // If this local RNIC is inactive/unhealthy, the remote rail is not the
    // problem. Move queued work to another local RNIC while preserving the
    // already selected peer rail.
    if (!context_.active()) {
        auto local_slice_queue_clone = local_slice_queue;
        local_slice_queue.clear();
        for (auto &entry : local_slice_queue_clone) {
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            if (adaptive_congestion_control_.enabled()) {
                const auto local_nic_path = context_.nicPath();
                for (auto *slice : entry.second)
                    adaptive_congestion_control_.observeUnavailable(
                        slice, local_nic_path,
                        TaskCongestionFailureScope::kDevice, std::nullopt,
                        TaskCongestionReason::kNoUsablePath);
            }
#endif
            redispatch(entry.second, thread_id, true);
        }
        return;
    }

    // Redispatch slices to other endpoints, for temporary failures
    thread_local int tl_redispatch_counter = 0;
    if (tl_redispatch_counter <
        redispatch_counter_.load(std::memory_order_relaxed)) {
        tl_redispatch_counter =
            redispatch_counter_.load(std::memory_order_relaxed);
        auto local_slice_queue_clone = local_slice_queue;
        local_slice_queue.clear();
        bool handoff_to_local_worker = !context_.active();
        for (auto &entry : local_slice_queue_clone)
            redispatch(entry.second, thread_id, handoff_to_local_worker);
        return;
    }

#ifdef CONFIG_CACHE_ENDPOINT
    thread_local uint64_t tl_last_cache_ts = getCurrentTimeInNano();
    thread_local std::unordered_map<std::string, std::shared_ptr<RdmaEndPoint>>
        endpoint_map;
    uint64_t current_ts = getCurrentTimeInNano();
    if (current_ts - tl_last_cache_ts > 1000000000) {
        endpoint_map.clear();
        tl_last_cache_ts = current_ts;
    }
#endif

    if (context_.dcEnabled()) {
        context_.dcContext()->processDciRecovery(thread_id);
    }

    uint64_t &worker_cancel_epoch = collective_slice_cancel_epoch_[thread_id];
    const uint64_t pre_cancel_epoch = Transport::BatchDesc::cancelEpoch();
    if (worker_cancel_epoch != pre_cancel_epoch) {
        for (auto &entry : local_slice_queue) {
            if (!entry.second.empty()) failCancelledSlices(entry.second);
        }
        worker_cancel_epoch = pre_cancel_epoch;
    }

    SliceList failed_slice_list;
    for (auto &entry : local_slice_queue) {
        if (entry.second.empty()) continue;
        // Re-check before posting each peer (including DC and fake-post paths)
        // in case a cancellation arrived while posting an earlier peer.
        // Do not advance worker_cancel_epoch here so other peers remain
        // eligible for a full sweep on the next tick.
        if (Transport::BatchDesc::cancelEpoch() != worker_cancel_epoch) {
            failCancelledSlices(entry.second);
            if (entry.second.empty()) continue;
        }
#ifdef USE_FAKE_POST_SEND
        for (auto &slice : entry.second) slice->markSuccess();
        processed_slice_count_.fetch_add(entry.second.size());
        entry.second.clear();
#else
        // Check the connection pause before looking up or creating an endpoint.
        // A paused peer is a policy decision, not a new path failure: routing
        // it through setupConnectionsByActive() would return ERR_ENDPOINT,
        // delete the endpoint, and refresh the pause without attempting a
        // connection. Keeping the check here gives the pause a hard retry
        // deadline; only a genuine connection/QP failure can arm or extend it.
        RailHealthSnapshot *health_output = nullptr;
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        RailHealthSnapshot health;
        if (adaptive_congestion_control_.enabled()) health_output = &health;
#endif
        if (!isRailAvailable(entry.first, health_output) ||
            context_.isConnectPaused(entry.first)) {
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            for (auto *slice : entry.second)
                adaptive_congestion_control_.observeUnavailable(
                    slice, entry.first, TaskCongestionFailureScope::kRoute,
                    health.paused
                        ? std::optional<uint64_t>(health.retry_after_ns)
                        : std::nullopt);
#endif
            for (auto &slice : entry.second) failed_slice_list.push_back(slice);
            entry.second.clear();
            continue;
        }
        if (context_.dcEnabled()) {
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            if (adaptive_congestion_control_.enabled()) {
                adaptive_congestion_control_.prepare(entry.second, entry.first);
                const size_t admitted_count =
                    adaptive_congestion_control_.gate(entry.second);
                if (admitted_count != 0) {
                    const size_t failed_before = failed_slice_list.size();
                    const size_t queued_before = entry.second.size();
                    context_.dcContext()->submitPostSend(
                        thread_id, entry.first, entry.second, failed_slice_list,
                        admitted_count);
                    const size_t consumed = queued_before - entry.second.size();
                    for (size_t i = failed_before; i < failed_slice_list.size();
                         ++i) {
                        adaptive_congestion_control_.releaseUnposted(
                            failed_slice_list[i]);
                    }
                    for (size_t i = 0; i < admitted_count - consumed; ++i)
                        adaptive_congestion_control_.releaseUnposted(
                            entry.second[i]);
                }
            } else {
#endif
                context_.dcContext()->submitPostSend(
                    thread_id, entry.first, entry.second, failed_slice_list);
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            }
#endif
            // This includes short posts, zero DCI/CQ credit, target-id splits,
            // and ACC-gated leftovers.
            failLeftoverCancelledSlices(entry.second, worker_cancel_epoch);
            continue;
        }
        auto endpoint_lifecycle_lock =
            context_.lockEndpointLifecycle(entry.first);
#ifdef CONFIG_CACHE_ENDPOINT
        auto &endpoint = endpoint_map[entry.first];
        if (endpoint == nullptr || !endpoint->active())
            endpoint = context_.endpoint(entry.first,
                                         cqIndexForPostingThread(thread_id));
#else
        auto endpoint =
            context_.endpoint(entry.first, cqIndexForPostingThread(thread_id));
#endif
        if (!endpoint) {
            for (auto &slice : entry.second) failed_slice_list.push_back(slice);
            entry.second.clear();
            continue;
        }
        auto pending = pending_setups.find(entry.first);
        // Passive setup can connect an endpoint before active admission.
        // Only a submitted RPC needs to be consumed before using the QPs.
        if (pending != pending_setups.end() &&
            !pending->second.result.valid() && endpoint->connected()) {
            pending_setups.erase(pending);
        }
        if (!endpoint->connected() || pending_setups.count(entry.first)) {
            auto fail_queued = [&] {
                for (auto *slice : entry.second) slice->markFailed();
                processed_slice_count_.fetch_add(entry.second.size());
                entry.second.clear();
            };
            auto &setup = pending_setups[entry.first];
            if (!setup.endpoint) {
                setup.deadline = std::chrono::steady_clock::now() +
                                 std::chrono::seconds(
                                     globalConfig().handshake_connect_timeout);
            }
            if (!setup.result.valid()) {
                if (std::chrono::steady_clock::now() >= setup.deadline) {
                    fail_queued();
                    pending_setups.erase(entry.first);
                    continue;
                }
                setup.endpoint = endpoint;
            }
            auto setup_result = setupEndpointByActiveOutsideLifecycleGate(
                context_, entry.first, setup.endpoint, endpoint_lifecycle_lock,
                setup.result, [this, thread_id] {
                    if (!hasOutstandingCq(thread_id)) return 0;
                    return performPollCq(thread_id, true);
                });
            if (setup_result.pending) continue;
            const bool endpoint_current =
                setup_result.endpoint_current &&
                endpoint.get() == setup.endpoint.get();
            pending_setups.erase(entry.first);
            if (isHandshakeRpcFailure(setup_result.ret)) {
                fail_queued();
                continue;
            }
            if (!endpoint_current) {
                LOG(WARNING)
                    << "Worker: Endpoint changed while active handshake was "
                       "outstanding: "
                    << entry.first << ", retrying queued slices";
#ifdef CONFIG_CACHE_ENDPOINT
                endpoint.reset();
#endif
                for (auto &slice : entry.second)
                    failed_slice_list.push_back(slice);
                entry.second.clear();
                continue;
            }
            int setup_ret = setup_result.ret;
            if (setup_ret) {
                // Active handshake setup failures are ambiguous: the failed
                // side may be the peer rail, or this local RNIC may have just
                // gone inactive. Prefer switching peer rails when one is
                // available; otherwise hand off to another local RNIC only when
                // this context is already known inactive.
                bool local_context_inactive = !context_.active();
                bool has_peer_alternative = false;
                for (auto &slice : entry.second) {
                    if (hasAvailablePeerRailAlternative(slice, entry.first)) {
                        has_peer_alternative = true;
                        break;
                    }
                }
                LOG(WARNING) << "Worker: Cannot make connection for endpoint: "
                             << entry.first
                             << (has_peer_alternative
                                     ? ", pausing peer rail and retrying "
                                       "through an alternate peer RNIC"
                                 : local_context_inactive
                                     ? ", local RNIC is inactive; "
                                       "trying another local RNIC"
                                     : ", no alternate peer RNIC is available; "
                                       "retrying without pausing peer rail");
                if (has_peer_alternative) {
                    markRailFailed(entry.first, true);
                    redispatch_counter_++;
                } else if (local_context_inactive) {
                    context_.set_active(false);
                    refreshPublishedLocalTopology();
                    redispatch_counter_++;
                }
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
                adaptive_congestion_control_.retireEndpoint(entry.first,
                                                            endpoint.get());
#endif
                context_.deleteEndpointByPtr(endpoint.get());
                for (auto &slice : entry.second) {
                    if (!has_peer_alternative && local_context_inactive &&
                        tryHandoffToAnotherLocalWorker(slice)) {
                        processed_slice_count_++;
                    } else {
                        failed_slice_list.push_back(slice);
                    }
                }
                entry.second.clear();
                continue;
            }
        }
        if (!endpoint->readyToSend()) {
            if (endpoint->readyAckTimedOut()) {
                LOG(ERROR) << "Worker: Timed out waiting for RDMA ready ACK "
                           << "for endpoint: " << entry.first
                           << ", deleting endpoint";
                markRailFailed(entry.first, true);
                redispatch_counter_++;
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
                adaptive_congestion_control_.retireEndpoint(entry.first,
                                                            endpoint.get());
#endif
                context_.deleteEndpointByPtr(endpoint.get());
                for (auto &slice : entry.second)
                    failed_slice_list.push_back(slice);
                entry.second.clear();
            }
            continue;
        }
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        if (adaptive_congestion_control_.enabled()) {
            adaptive_congestion_control_.prepare(entry.second, entry.first);
            adaptive_congestion_control_.bindEndpoint(entry.second.front(),
                                                      endpoint.get());
            const size_t admitted_count =
                adaptive_congestion_control_.gate(entry.second);
            if (admitted_count != 0) {
                const size_t failed_before = failed_slice_list.size();
                const size_t queued_before = entry.second.size();
                endpoint->submitPostSendLimited(entry.second, failed_slice_list,
                                                admitted_count);
                const size_t consumed = queued_before - entry.second.size();
                for (size_t i = failed_before; i < failed_slice_list.size();
                     ++i) {
                    adaptive_congestion_control_.releaseUnposted(
                        failed_slice_list[i]);
                }
                for (size_t i = 0; i < admitted_count - consumed; ++i)
                    adaptive_congestion_control_.releaseUnposted(
                        entry.second[i]);
            }
        } else {
#endif
            endpoint->submitPostSend(entry.second, failed_slice_list);
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        }
#endif
        if (!endpoint->active()) {
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            if (adaptive_congestion_control_.enabled()) {
                adaptive_congestion_control_.retireEndpoint(entry.first,
                                                            endpoint.get());
            }
#endif
            context_.deleteEndpointByPtr(endpoint.get());
        }
        // This includes short posts, a rejected chain, and zero CQ credit.
        // No terminal callbacks under the endpoint lifecycle lock.
        failLeftoverCancelledSlices(entry.second, worker_cancel_epoch,
                                    &endpoint_lifecycle_lock);
#endif
    }

    if (!failed_slice_list.empty()) {
        SliceList retry_list;
        SliceList local_retry_list;
        for (auto &slice : failed_slice_list) {
            if (shouldRetrySlice(slice)) {
                if (!context_.active())
                    local_retry_list.push_back(slice);
                else
                    retry_list.push_back(slice);
            } else {
                slice->markFailed();
                processed_slice_count_++;
            }
        }
        if (!retry_list.empty()) {
            redispatch(retry_list, thread_id);
        }
        if (!local_retry_list.empty())
            redispatch(local_retry_list, thread_id, true);
    }
}

int WorkerPool::performPollCq(int thread_id, bool defer_local_redispatch) {
    if (context_.cqCount() <= 0) return 0;
    if (thread_id < 0 || thread_id >= worker_count_) return 0;

    const uint64_t poll_ts = getCurrentTimeInNano();
    const uint64_t previous_poll_ts =
        last_poll_ts_ns_.exchange(poll_ts, std::memory_order_release);
    last_poll_ts_ns_.notify_all();
    if (previous_poll_ts > 0 && poll_ts > previous_poll_ts) {
        const uint64_t interval = poll_ts - previous_poll_ts;
        last_poll_interval_ns_.store(interval, std::memory_order_relaxed);
        uint64_t previous_max =
            max_poll_interval_ns_.load(std::memory_order_relaxed);
        while (interval > previous_max &&
               !max_poll_interval_ns_.compare_exchange_weak(
                   previous_max, interval, std::memory_order_relaxed)) {
        }
    }

    constexpr size_t kPollCount = 256;
    const int cq_index = cqIndexForPostingThread(thread_id);
    if (cq_index < 0) return 0;
    if (!context_.cq(cq_index)) return 0;
    ibv_wc wc[kPollCount];
    int nr_poll = context_.poll(kPollCount, wc, cq_index);
    if (nr_poll < 0) {
        LOG(ERROR) << "Worker: Failed to poll completion queues";
        return nr_poll;
    }
    if (nr_poll == 0) {
        if (context_.dcEnabled() &&
            context_.dcContext()->hasPendingRecovery(thread_id)) {
            context_.dcContext()->processDciRecovery(thread_id);
        }
        return 0;
    }

    int wr_retired = 0;
    const bool use_fifo =
        !context_.dcEnabled() && globalConfig().rdma_signal_interval > 1;
    const bool track_posted = globalConfig().track_rdma_posted_slices;

    std::atomic<int> *last_qp_depth = nullptr;
    int qp_depth_batch = 0;
    auto flush_qp_depth = [&]() {
        if (last_qp_depth && qp_depth_batch) {
            last_qp_depth->fetch_sub(qp_depth_batch, std::memory_order_acq_rel);
        }
        last_qp_depth = nullptr;
        qp_depth_batch = 0;
    };

#ifdef WITH_METRICS
    RailCounters *last_rail = nullptr;
    uint64_t rail_bytes = 0;
    uint64_t rail_latency_ns = 0;
    uint64_t rail_completions = 0;
    uint64_t rail_errors = 0;
    auto flush_rail_metrics = [&]() {
        if (!last_rail) return;
        if (rail_bytes)
            last_rail->bytes.fetch_add(rail_bytes, std::memory_order_relaxed);
        if (rail_latency_ns)
            last_rail->latency_ns.fetch_add(rail_latency_ns,
                                            std::memory_order_relaxed);
        if (rail_errors)
            last_rail->errors.fetch_add(rail_errors, std::memory_order_relaxed);
        if (rail_completions)
            last_rail->completions.fetch_add(rail_completions,
                                             std::memory_order_relaxed);
        last_rail = nullptr;
        rail_bytes = 0;
        rail_latency_ns = 0;
        rail_completions = 0;
        rail_errors = 0;
    };
#endif

    if (!use_fifo) {
        size_t valid_count = 0;
        for (int i = 0; i < nr_poll; ++i) {
            Transport::Slice *completed = (Transport::Slice *)wc[i].wr_id;
            if (!completed) continue;
            assert(postingThreadForPeer(completed->peerNicPath()) == thread_id);
            if (completed->rdma.qp_depth) {
                if (completed->rdma.qp_depth != last_qp_depth) {
                    flush_qp_depth();
                    last_qp_depth = completed->rdma.qp_depth;
                }
                ++qp_depth_batch;
            }
            ++wr_retired;
#ifdef WITH_METRICS
            // Registry entries remain valid after endpoint reclamation, so
            // batching RailCounters updates across CQEs is lifetime-safe.
            auto *rail =
                completed->rdma.endpoint
                    ? completed->rdma.endpoint->railCounters()
                    : (context_.dcEnabled()
                           ? context_.dcContext()->railCountersForSlice(
                                 completed)
                           : nullptr);
            if (rail) {
                if (rail != last_rail) {
                    flush_rail_metrics();
                    last_rail = rail;
                }
                rail_bytes += completed->length;
                const auto post_ts = completed->ts;
                if (post_ts > 0 && static_cast<uint64_t>(post_ts) < poll_ts) {
                    rail_latency_ns += (poll_ts - post_ts);
                }
                if (wc[i].status != IBV_WC_SUCCESS &&
                    wc[i].status != IBV_WC_WR_FLUSH_ERR) {
                    ++rail_errors;
                }
                ++rail_completions;
            }
#endif
            if (context_.dcEnabled()) {
                context_.dcContext()->onSliceCompleted(thread_id, completed);
            }
            if (valid_count != static_cast<size_t>(i)) wc[valid_count] = wc[i];
            ++valid_count;
        }
        flush_qp_depth();
#ifdef WITH_METRICS
        flush_rail_metrics();
#endif
        if (track_posted && valid_count > 0) {
            std::lock_guard<std::mutex> lock(posted_slices_mutex_);
            for (size_t i = 0; i < valid_count; ++i) {
                posted_slices_.erase(
                    reinterpret_cast<Transport::Slice *>(wc[i].wr_id));
            }
        }
        if (wr_retired)
            context_.cqOutstandingCount(cq_index)->fetch_sub(
                wr_retired, std::memory_order_acq_rel);
        if (valid_count > 0)
            processCompletions(thread_id, wc, valid_count,
                               defer_local_redispatch);
        if (context_.dcEnabled() &&
            context_.dcContext()->hasPendingRecovery(thread_id)) {
            context_.dcContext()->processDciRecovery(thread_id);
        }
        return nr_poll;
    }

    std::vector<ibv_wc> wc_list;
    wc_list.reserve(static_cast<size_t>(nr_poll));
    std::vector<Transport::Slice *> drained;
    for (int i = 0; i < nr_poll; ++i) {
        Transport::Slice *completed = (Transport::Slice *)wc[i].wr_id;
        if (!completed) continue;
        assert(postingThreadForPeer(completed->peerNicPath()) == thread_id);
#ifdef WITH_METRICS
        auto *rail = completed->rdma.endpoint
                         ? completed->rdma.endpoint->railCounters()
                         : nullptr;
#endif
        drained.clear();
        if (completed->rdma.endpoint) {
            const size_t n = completed->rdma.endpoint->collectPostedCompletions(
                completed, drained);
            // Stale CQE for a WR already retired by an earlier CQE. Do not
            // complete the slice again and do not charge cq_outstanding:
            // that WR was subtracted when it left the FIFO.
            if (n == 0) continue;
        } else {
            drained.push_back(completed);
            if (completed->rdma.qp_depth) {
                if (completed->rdma.qp_depth != last_qp_depth) {
                    flush_qp_depth();
                    last_qp_depth = completed->rdma.qp_depth;
                }
                ++qp_depth_batch;
            }
        }
        wr_retired += static_cast<int>(drained.size());
#ifdef WITH_METRICS
        if (rail) {
            if (rail != last_rail) {
                flush_rail_metrics();
                last_rail = rail;
            }
            for (const auto *slice : drained) rail_bytes += slice->length;
            const auto post_ts = completed->ts;
            if (post_ts > 0 && static_cast<uint64_t>(post_ts) < poll_ts) {
                rail_latency_ns += (poll_ts - post_ts) * drained.size();
            }
            if (wc[i].status != IBV_WC_SUCCESS &&
                wc[i].status != IBV_WC_WR_FLUSH_ERR) {
                ++rail_errors;
            }
            rail_completions += drained.size();
        }
#endif
        if (track_posted) {
            std::lock_guard<std::mutex> lock(posted_slices_mutex_);
            for (auto *slice : drained) posted_slices_.erase(slice);
        }
        const ibv_wc_status prefix_status = wc[i].status == IBV_WC_WR_FLUSH_ERR
                                                ? IBV_WC_WR_FLUSH_ERR
                                                : IBV_WC_SUCCESS;
        for (size_t j = 0; j < drained.size(); ++j) {
            ibv_wc expanded = wc[i];
            expanded.wr_id = reinterpret_cast<uint64_t>(drained[j]);
            if (j + 1 < drained.size()) expanded.status = prefix_status;
            wc_list.push_back(expanded);
        }
    }
    flush_qp_depth();
#ifdef WITH_METRICS
    flush_rail_metrics();
#endif
    if (wr_retired)
        context_.cqOutstandingCount(cq_index)->fetch_sub(
            wr_retired, std::memory_order_acq_rel);

    if (!wc_list.empty())
        processCompletions(thread_id, wc_list.data(), wc_list.size(),
                           defer_local_redispatch);
    return nr_poll;
}

void WorkerPool::processCompletions(int thread_id,
                                    const std::vector<ibv_wc> &wc_list,
                                    bool defer_local_redispatch) {
    processCompletions(thread_id, wc_list.data(), wc_list.size(),
                       defer_local_redispatch);
}

void WorkerPool::processCompletions(int thread_id, const ibv_wc *wc_arr,
                                    size_t wc_count,
                                    bool defer_local_redispatch) {
    if (wc_count == 0) return;
    bool all_success = true;
    for (size_t i = 0; i < wc_count; ++i) {
        if (wc_arr[i].status != IBV_WC_SUCCESS) {
            all_success = false;
            break;
        }
    }
    if (all_success) {
#ifndef USE_EVENT_DRIVEN_COMPLETION
        Transport::BatchID pinned_batch_id = 0;
        uint64_t batch_completed = 0;
        auto flush_pinned_batch = [&]() {
            if (!pinned_batch_id) return;
            auto &bd = Transport::toBatchDesc(pinned_batch_id);
            if (batch_completed) {
                bd.finished_task_count.fetch_add(batch_completed,
                                                 std::memory_order_acq_rel);
            }
            bd.active_completion_callbacks.fetch_sub(1,
                                                     std::memory_order_acq_rel);
            pinned_batch_id = 0;
            batch_completed = 0;
        };
#endif
        for (size_t i = 0; i < wc_count; ++i) {
            const auto &wc = wc_arr[i];
            Transport::Slice *slice = (Transport::Slice *)wc.wr_id;
            assert(slice);
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            if (adaptive_congestion_control_.enabled())
                adaptive_congestion_control_.complete(slice, wc.status,
                                                      wc.vendor_err);
#endif
            if (slice->rdma.auto_gid_token.observe_success) {
                recordAutoGidDataPathSuccess(slice);
            }
#ifndef USE_EVENT_DRIVEN_COMPLETION
            Transport::TransferTask *t =
                slice->task.load(std::memory_order_acquire);
            const Transport::BatchID bid = t ? t->batch_id : 0;
            if (bid && !Transport::toBatchDesc(bid).event_enabled &&
                __atomic_load_n(&t->slice_count, __ATOMIC_ACQUIRE) == 1 &&
                __atomic_load_n(&t->completion_state, __ATOMIC_ACQUIRE) ==
                    Transport::Slice::kCompletionSealBit) {
                if (bid != pinned_batch_id) {
                    flush_pinned_batch();
                    Transport::toBatchDesc(bid)
                        .active_completion_callbacks.fetch_add(
                            1, std::memory_order_acq_rel);
                    pinned_batch_id = bid;
                }
                slice->status = Transport::Slice::SUCCESS;
                __atomic_store_n(&t->transferred_bytes, slice->length,
                                 __ATOMIC_RELAXED);
                __atomic_store_n(&t->success_slice_count, 1, __ATOMIC_RELEASE);
                __atomic_store_n(&t->completion_published, true,
                                 __ATOMIC_RELEASE);
                __atomic_store_n(&t->completion_state,
                                 Transport::Slice::kCompletionSealBit | 1,
                                 __ATOMIC_RELEASE);
                ++batch_completed;
                continue;
            }
            flush_pinned_batch();
#endif
            slice->markSuccess();
        }
#ifndef USE_EVENT_DRIVEN_COMPLETION
        flush_pinned_batch();
#endif
        processed_slice_count_.fetch_add(static_cast<int>(wc_count));
        markContextSuccess();
        return;
    }
    // Slices this call drove to a terminal state, successes and
    // retry-exhausted failures alike; folded into processed_slice_count_,
    // which gates worker parking. Every terminal outcome below goes through
    // finalize_slice() so it is counted exactly once. Slices handed to
    // redispatch() are not terminal here and are accounted for there.
    int processed_slice_count = 0;
    // Successful completions only, kept apart because it clears the context
    // health counter. A completion error is no evidence that this RNIC can
    // still move data, including IBV_WC_WR_FLUSH_ERR, which only reports WRs
    // the hardware discarded after the QP had already entered ERR.
    int succeeded_slice_count = 0;
    auto finalize_slice = [&](Transport::Slice *slice, bool success) {
        if (success) {
            slice->markSuccess();
            succeeded_slice_count++;
        } else {
            slice->markFailed();
        }
        processed_slice_count++;
    };
    std::unordered_set<RdmaEndPoint *> local_failed_endpoints;
    // Peer NIC paths already charged a local-fault error this pass. A QP that
    // takes a local fault completes every WR it still holds, so one burst must
    // count as one error against the path, not one per slice.
    std::unordered_set<std::string> local_failed_peer_paths;
    bool recorded_local_context_failure = false;
    SliceList failed_slice_list;
    SliceList local_failed_slice_list;

    for (size_t wc_idx = 0; wc_idx < wc_count; ++wc_idx) {
        const auto &wc = wc_arr[wc_idx];
        Transport::Slice *slice = (Transport::Slice *)wc.wr_id;
        assert(slice);
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        if (adaptive_congestion_control_.enabled())
            adaptive_congestion_control_.complete(slice, wc.status,
                                                  wc.vendor_err);
#endif
        if (wc.status != IBV_WC_SUCCESS) {
            // Flush errors are generated when QPs transition to ERR state
            // during normal endpoint destruction (beginDestroy). They are not
            // real network errors and should not trigger rail failure handling
            // or endpoint deletion.
            if (wc.status == IBV_WC_WR_FLUSH_ERR) {
                if (!context_.active()) {
                    if (globalConfig().trace)
                        LOG(INFO) << "Worker: WR flush error on inactive "
                                  << "local context " << context_.deviceName()
                                  << " (peer_nic: " << slice->peerNicPath()
                                  << "), handing off if retry allows";
                    if (shouldRetrySlice(slice))
                        local_failed_slice_list.push_back(slice);
                    else
                        finalize_slice(slice, false);
                } else {
                    if (globalConfig().trace)
                        LOG(INFO) << "Worker: WR flush error (peer_nic: "
                                  << slice->peerNicPath()
                                  << "), redispatching if retry allows";
                    if (shouldRetrySlice(slice))
                        failed_slice_list.push_back(slice);
                    else
                        finalize_slice(slice, false);
                }
                continue;
            }

            auto endpoint_lifecycle_lock =
                context_.lockEndpointLifecycle(slice->peerNicPath());

            // Completion errors are split by local context health. Local faults
            // hand off to another local RNIC; remote/default faults keep this
            // local context and switch peer rails.
            LOG(ERROR) << "Worker: Process failed for slice (opcode: "
                       << slice->opcode
                       << ", source_addr: " << slice->source_addr
                       << ", length: " << slice->length
                       << ", dest_addr: " << (void *)slice->rdma.dest_addr
                       << ", local_nic: " << context_.deviceName()
                       << ", peer_nic: " << slice->peerNicPath()
                       << ", dest_rkey: " << slice->rdma.dest_rkey
                       << ", retry_cnt: " << slice->rdma.retry_cnt
                       << ", max_retry_cnt: " << slice->rdma.max_retry_cnt
                       << "): " << ibv_wc_status_str(wc.status);
            if (context_.dcEnabled()) {
                context_.dcContext()->onDciWcError(
                    thread_id, slice->rdma.qp_index, slice->peerNicPath());
            }
            auto *retry_list = &failed_slice_list;
            const bool local_wc_failure = isLocalWcFailure(wc);
            if (!context_.active() || local_wc_failure) {
                // A local completion fault retires the endpoint, and the slice
                // is handed to another local RNIC that rebuilds its own
                // endpoint to the same peer NIC. If the fault keeps recurring
                // nothing throttles that cycle: the rail is deliberately not
                // paused on the local path, and the context failure counter is
                // cleared by any concurrent success, so both RNICs re-handshake
                // the same peer as fast as the workers spin. Charge the path an
                // error instead -- without an immediate pause, so a one-off
                // fault still costs nothing -- and let kRailErrorThreshold stop
                // the rebuild loop from this context. See issue #3299.
                if (local_wc_failure &&
                    local_failed_peer_paths.insert(slice->peerNicPath())
                        .second) {
                    markRailFailed(slice->peerNicPath());
                }
                if (!recorded_local_context_failure) {
                    handleLocalFailure(slice->peerNicPath(),
                                       slice->rdma.endpoint);
                    recorded_local_context_failure = true;
                    if (slice->rdma.endpoint)
                        local_failed_endpoints.insert(slice->rdma.endpoint);
                } else if (slice->rdma.endpoint &&
                           !local_failed_endpoints.count(
                               slice->rdma.endpoint)) {
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
                    adaptive_congestion_control_.retireEndpoint(
                        slice->peerNicPath(), slice->rdma.endpoint);
#endif
                    context_.deleteEndpointByPtr(slice->rdma.endpoint);
                    local_failed_endpoints.insert(slice->rdma.endpoint);
                }
                retry_list = &local_failed_slice_list;
            } else {
                bool auto_gid_recovery = false;
                if (wc.status == IBV_WC_RETRY_EXC_ERR) {
                    auto_gid_recovery = recordAutoGidDataPathFailure(slice);
                }
                if (!auto_gid_recovery && hasAvailablePeerRailAlternative(
                                              slice, slice->peerNicPath())) {
                    markRailFailed(slice->peerNicPath(), true);
                    redispatch_counter_++;
                }
                if (slice->rdma.endpoint) {
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
                    adaptive_congestion_control_.retireEndpoint(
                        slice->peerNicPath(), slice->rdma.endpoint);
#endif
                    context_.deleteEndpointByPtr(slice->rdma.endpoint);
                }
            }
            if (shouldRetrySlice(slice)) {
                retry_list->push_back(slice);
            } else {
                finalize_slice(slice, false);
            }
        } else {
            if (slice->rdma.auto_gid_token.observe_success) {
                recordAutoGidDataPathSuccess(slice);
            }
            finalize_slice(slice, true);
        }
    }

    if (processed_slice_count)
        processed_slice_count_.fetch_add(processed_slice_count);
    // Clear the consecutive-failure counter only on proven data movement, so
    // that repeated local completion failures can still reach the threshold
    // and retire this RNIC (see handleLocalFailure()).
    if (succeeded_slice_count) markContextSuccess();

    if (!local_failed_slice_list.empty()) {
        redispatch(local_failed_slice_list, thread_id, true,
                   defer_local_redispatch);
    }
    if (!failed_slice_list.empty()) {
        redispatch(failed_slice_list, thread_id, false, defer_local_redispatch);
    }
}

bool WorkerPool::recordAutoGidDataPathFailure(Transport::Slice *slice) {
    const auto token = slice->rdma.auto_gid_token;
    if (!token.valid || !context_.autoGidSelectionEnabled() ||
        globalConfig().auto_gid_max_retries <= 0) {
        return false;
    }
    auto action = context_.recordAutoGidCompletion(
        slice->peerNicPath(), {token.endpoint_id, token.selection_epoch},
        /*success=*/false);
    return action != AutoGidDataPathAction::kExhausted &&
           action != AutoGidDataPathAction::kUnavailable;
}

void WorkerPool::recordAutoGidDataPathSuccess(Transport::Slice *slice) {
    const auto token = slice->rdma.auto_gid_token;
    if (!token.valid) return;
    context_.recordAutoGidCompletion(slice->peerNicPath(),
                                     {token.endpoint_id, token.selection_epoch},
                                     /*success=*/true);
}

void WorkerPool::redispatch(std::vector<Transport::Slice *> &slice_list,
                            int thread_id, bool handoff_to_local_worker,
                            bool defer_local_redispatch, bool metadata_ready) {
    if (!handoff_to_local_worker && !metadata_ready) {
        auto &pending = pending_redispatch_[thread_id];
        for (auto *slice : slice_list) {
            if (Transport::isSliceCancelled(slice) ||
                slice->rdma.retry_cnt >= slice->rdma.max_retry_cnt) {
                slice->markFailed();
                processed_slice_count_++;
                continue;
            }
            auto old = pending.find(slice->target_id);
            if (old != pending.end() && !old->second.result.valid() &&
                std::chrono::steady_clock::now() >= old->second.deadline) {
                for (auto *expired : old->second.slices) expired->markFailed();
                processed_slice_count_.fetch_add(old->second.slices.size());
                pending.erase(old);
            }
            auto &retry = pending[slice->target_id];
            if (retry.slices.empty()) {
                retry.deadline = std::chrono::steady_clock::now() +
                                 std::chrono::seconds(
                                     globalConfig().handshake_connect_timeout);
            }
            retry.slices.push_back(slice);
        }
        return;
    }
    std::unordered_map<SegmentID, std::shared_ptr<Transport::SegmentDesc>>
        segment_desc_map;
    int shared_redispatch_count = 0;
    // Remote redispatch needs target metadata to choose a new peer RNIC.
    // Local handoff keeps the peer RNIC fixed and only switches source RNIC, so
    // it can skip this lookup.
    if (!handoff_to_local_worker) {
        for (auto &slice : slice_list) {
            auto target_id = slice->target_id;
            if (!segment_desc_map.count(target_id)) {
                segment_desc_map[target_id] =
                    context_.engine().meta()->getCachedSegmentDescByID(
                        target_id);
            }
        }
    }

    for (auto &slice : slice_list) {
        if (slice->rdma.retry_cnt >= slice->rdma.max_retry_cnt ||
            Transport::isSliceCancelled(slice)) {
            slice->markFailed();
            processed_slice_count_++;
        } else {
            if (handoff_to_local_worker) {
                if (tryHandoffToAnotherLocalWorker(slice)) {
                    processed_slice_count_++;
                    continue;
                }
                // A local RNIC failure cannot be repaired by keeping this
                // worker/context and changing the remote rail. If no other
                // local worker can take the slice, fail it immediately.
                slice->markFailed();
                processed_slice_count_++;
                continue;
            }

            // Remote-side/default policy: keep local context fixed and switch
            // remote path.
            auto &peer_segment_desc = segment_desc_map[slice->target_id];
            int buffer_id, device_id;
            if (!peer_segment_desc ||
                selectPeerDevice(peer_segment_desc.get(), slice->rdma.dest_addr,
                                 slice->length, context_.deviceName(),
                                 buffer_id, device_id, slice->rdma.retry_cnt)) {
                LOG(ERROR) << "Worker: Cannot redispatch slice for target "
                           << slice->target_id
                           << ", peer segment unavailable or no target RNIC, "
                           << "dest_addr=" << (void *)slice->rdma.dest_addr
                           << ", length=" << slice->length
                           << ", retry_cnt=" << slice->rdma.retry_cnt;
                slice->markFailed();
                processed_slice_count_++;
                continue;
            }
            slice->rdma.dest_rkey =
                peer_segment_desc->buffers[buffer_id].rkey[device_id];
            const std::string *peer_nic_path =
                &peer_segment_desc->internedNicPath(
                    static_cast<size_t>(device_id));
            if (!isRailAvailable(*peer_nic_path)) {
                bool found = false;
                const auto &peer_buffer = peer_segment_desc->buffers[buffer_id];
                for (size_t alt_dev_id = 0;
                     alt_dev_id < peer_segment_desc->devices.size();
                     ++alt_dev_id) {
                    if (alt_dev_id == (size_t)device_id ||
                        !RdmaTransport::hasValidRkey(
                            peer_segment_desc.get(), peer_buffer,
                            static_cast<int>(alt_dev_id))) {
                        continue;
                    }
                    const auto &alt_path =
                        peer_segment_desc->internedNicPath(alt_dev_id);
                    if (isRailAvailable(alt_path)) {
                        device_id = static_cast<int>(alt_dev_id);
                        slice->rdma.dest_rkey =
                            peer_segment_desc->buffers[buffer_id]
                                .rkey[device_id];
                        peer_nic_path = &alt_path;
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    LOG(ERROR)
                        << "Worker: Cannot redispatch slice because all peer "
                           "rails are paused for target "
                        << slice->target_id
                        << ", selected peer=" << *peer_nic_path
                        << ", retry_cnt=" << slice->rdma.retry_cnt;
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
                    adaptive_congestion_control_.observeUnavailable(
                        slice, *peer_nic_path,
                        TaskCongestionFailureScope::kRoute, std::nullopt,
                        TaskCongestionReason::kNoUsablePath);
#endif
                    slice->markFailed();
                    processed_slice_count_++;
                    continue;
                }
            }
            slice->interned_peer_nic_path = peer_nic_path;
            if (globalConfig().log_rdma_slice_affinity) {
                VLOG(1) << "RDMA slice affinity: source_location="
                        << sourceLocationOrUnknown(slice)
                        << ", target_location="
                        << resolveBufferLocation(
                               peer_segment_desc->buffers[buffer_id],
                               slice->rdma.dest_addr)
                        << ", local_device_name=" << context_.deviceName()
                        << ", peer_device_name="
                        << peer_segment_desc->devices[device_id].name
                        << ", target_id=" << slice->target_id
                        << ", source_addr=" << slice->source_addr
                        << ", dest_addr="
                        << reinterpret_cast<void *>(slice->rdma.dest_addr)
                        << ", length=" << slice->length
                        << ", retry_cnt=" << slice->rdma.retry_cnt;
            }
            slice->ts = 0;
            const int owner_thread = postingThreadForPeer(*peer_nic_path);
            if (owner_thread == thread_id && !defer_local_redispatch) {
                collective_slice_queue_[thread_id][*peer_nic_path].push_back(
                    slice);
            } else {
                enqueueSliceToOwner(slice);
                shared_redispatch_count++;
            }
        }
    }

    if (shared_redispatch_count &&
        parked_worker_count_.load(std::memory_order_acquire) > 0) {
        std::lock_guard<std::mutex> lock(cond_mutex_);
        cond_var_.notify_all();
    }
}

void WorkerPool::performPendingRedispatch(int thread_id) {
    auto &pending = pending_redispatch_[thread_id];
    for (auto it = pending.begin(); it != pending.end();) {
        auto &retry = it->second;
        // The RPC owns only metadata. A cancelled batch need not retain
        // slices while an unrelated or stalled lookup runs.
        const uint64_t pending_cancel_epoch =
            Transport::BatchDesc::cancelEpoch();
        if (retry.clean_cancel_epoch != pending_cancel_epoch) {
            failCancelledSlices(retry.slices);
            retry.clean_cancel_epoch = pending_cancel_epoch;
        }
        if (retry.slices.empty()) {
            it = pending.erase(it);
            continue;
        }
        if (!retry.result.valid()) {
            if (std::chrono::steady_clock::now() >= retry.deadline) {
                for (auto *slice : retry.slices) slice->markFailed();
                processed_slice_count_.fetch_add(retry.slices.size());
                it = pending.erase(it);
                continue;
            }
            retry.result = activeEndpointSetupExecutor().submit(
                getServerNameFromNicPath(retry.slices.front()->peerNicPath()),
                [metadata = context_.engine().meta(), target = it->first] {
                    return metadata->getSegmentDescByID(target, true)
                               ? 0
                               : ERR_METADATA;
                },
                ERR_METADATA);
        }
        if (!retry.result.valid() ||
            retry.result.wait_for(std::chrono::milliseconds(0)) !=
                std::future_status::ready) {
            ++it;
            continue;
        }
        consumeRpcResult(retry.result);
        // A failed fetch leaves the cache intact. Retry with the descriptor
        // still in the map, never a snapshot of a concurrently removed segment.
        auto slices = std::move(retry.slices);
        it = pending.erase(it);
        redispatch(slices, thread_id, !context_.active(),
                   /*defer_local_redispatch=*/false, /*metadata_ready=*/true);
    }
}

bool WorkerPool::tryHandoffToAnotherLocalWorker(Transport::Slice *slice) {
    // Local failover changes only the source RNIC. Keep target_id,
    // peer_nic_path, dest_addr, and dest_rkey intact; only replace source_lkey
    // for the selected alternate local context.
    auto local_segment_desc =
        context_.engine().meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    auto &contexts = context_.engine().context_list_;
    if (!local_segment_desc || contexts.size() <= 1) {
        return false;
    }

    int current_ctx_id = -1;
    for (size_t i = 0; i < contexts.size(); ++i) {
        if (contexts[i] && contexts[i].get() == &context_) {
            current_ctx_id = static_cast<int>(i);
            break;
        }
    }
    if (current_ctx_id < 0) {
        return false;
    }

    int start_ctx = static_cast<int>(slice->rdma.retry_cnt % contexts.size());
    for (size_t offset = 0; offset < contexts.size(); ++offset) {
        int device_id = (start_ctx + static_cast<int>(offset)) %
                        static_cast<int>(contexts.size());
        if (device_id == current_ctx_id) continue;

        auto &alt_ctx = contexts[device_id];
        if (!alt_ctx || !alt_ctx->active()) continue;

        int buffer_id = -1;
        for (size_t idx = 0; idx < local_segment_desc->buffers.size(); ++idx) {
            auto &buffer = local_segment_desc->buffers[idx];
            auto source = reinterpret_cast<uint64_t>(slice->source_addr);
            auto buffer_start = reinterpret_cast<uint64_t>(buffer.addr);
            auto buffer_end = buffer_start + buffer.length;
            if (buffer_start <= source &&
                source + slice->length <= buffer_end) {
                buffer_id = static_cast<int>(idx);
                break;
            }
        }
        if (buffer_id < 0) {
            continue;
        }
        const auto &local_buffer = local_segment_desc->buffers[buffer_id];
        const auto &lkey = local_buffer.lkey;
        if (!RdmaTransport::hasValidLkey(local_segment_desc.get(), local_buffer,
                                         device_id)) {
            continue;
        }

        slice->rdma.source_lkey = lkey[device_id];
        slice->rdma.endpoint = nullptr;
        slice->rdma.dc_target = nullptr;
        slice->ts = 0;

        std::vector<Transport::Slice *> handoff{slice};
        alt_ctx->worker_pool_->submitPreparedPostSend(handoff);

        VLOG(1) << "Local-side retry handed slice from worker pool on "
                << context_.deviceName() << " to worker pool on "
                << alt_ctx->deviceName() << " while keeping remote peer "
                << slice->peerNicPath();
        return true;
    }

    return false;
}

bool WorkerPool::hasOutstandingCq(int thread_id) {
    if (context_.cqCount() <= 0) return false;
    const int cq_index = cqIndexForPostingThread(thread_id);
    if (cq_index < 0) return false;
    return context_.cqOutstandingCount(cq_index)->load(
               std::memory_order_relaxed) > 0;
}

void WorkerPool::transferWorker(int thread_id) {
    bindToSocket(numa_socket_id_);
    // Busy-poll this long after the pool goes idle before parking
    // (MC_RDMA_WORKER_IDLE_SPIN_US, 100 ms by default).
    const uint64_t idle_spin_ns =
        globalConfig().rdma_worker_idle_spin_us * 1000;
    uint64_t last_wait_ts = getCurrentTimeInNano();
    while (workers_running_.load(std::memory_order_relaxed)) {
        auto processed_slice_count =
            processed_slice_count_.load(std::memory_order_relaxed);
        auto submitted_slice_count =
            submitted_slice_count_.load(std::memory_order_relaxed);
        if (processed_slice_count == submitted_slice_count &&
            !hasOutstandingCq(thread_id)) {
            uint64_t curr_wait_ts = getCurrentTimeInNano();
            if (curr_wait_ts - last_wait_ts > idle_spin_ns) {
                std::unique_lock<std::mutex> lock(cond_mutex_);
                parked_worker_count_.fetch_add(1, std::memory_order_acq_rel);
                // Double-check condition after acquiring lock to avoid lost
                // wakeup. parked_worker_count_ is set before this check so
                // producers that submit after it will notify this worker.
                if (processed_slice_count_.load(std::memory_order_relaxed) ==
                        submitted_slice_count_.load() &&
                    !hasOutstandingCq(thread_id)) {
                    cond_var_.wait_for(lock, std::chrono::seconds(1));
                }
                parked_worker_count_.fetch_sub(1, std::memory_order_acq_rel);
                last_wait_ts = curr_wait_ts;
            }
            continue;
        }
        performPostSend(thread_id);
#ifndef USE_FAKE_POST_SEND
        performPollCq(thread_id);
#endif
        last_wait_ts = getCurrentTimeInNano();
    }
}

int WorkerPool::doProcessContextEvents() {
    // The async fd is edge-triggered (joinNonblockingPollList) and
    // ibv_get_async_event() returns one record per read, so anything left
    // queued here waits for an unrelated later event to release it. Bursts
    // are routine -- IBV_EVENT_COMM_EST fires once per connection -- and a
    // backlog delays every event behind it, port and device errors included.
    while (true) {
        ibv_async_event event;
        bool event_acked = false;
        errno = 0;
        if (ibv_get_async_event(context_.context(), &event) < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) return 0;  // drained
            if (errno == EINTR) continue;
            return ERR_CONTEXT;
        }
        LOG(WARNING) << "Worker: Received context async event "
                     << ibv_event_type_str(event.event_type) << " for context "
                     << context_.deviceName();
        if (event.event_type == IBV_EVENT_QP_FATAL) {
            if (context_.dcEnabled()) {
                const uint32_t qp_num =
                    event.element.qp ? event.element.qp->qp_num : 0;
                ibv_ack_async_event(&event);
                event_acked = true;
                if (context_.dcContext()->onQpFatalAsyncEvent(qp_num) ==
                    QpFatalEventResult::kLocalDctRecoveryPending) {
                    pauseContextForDctRecovery();
                }
            } else {
                auto endpoint_ptr =
                    (RdmaEndPoint *)event.element.qp->qp_context;
                auto endpoint = context_.getEndpointByPtr(endpoint_ptr);

                /**
                 * There might be a deadlock if we call
                 * endpoint->set_active(false) before ack the event:
                 *
                 * Thread A:
                 *     Holding endpoint->lock_ and calling ibv_destroy_qp (if
                 * using eRDMA), ibv_destroy_qp will block until the event is
                 * acked.
                 *
                 * Thread B (this thread):
                 *     Calling endpoint->set_active(false), which blocks as
                 * endpoint->lock_ is held by Thread A.
                 */
                ibv_ack_async_event(&event);
                event_acked = true;

                /**
                 * After ack the event, use the tracked endpoint's peer path to
                 * serialize deletion with the same lifecycle gate as
                 * post/send and passive setup.
                 */
                if (endpoint) {
                    auto endpoint_lifecycle_lock =
                        context_.lockEndpointLifecycle(endpoint->peerNicPath());
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
                    adaptive_congestion_control_.retireEndpoint(
                        endpoint->peerNicPath(), endpoint.get());
#endif
                    context_.deleteEndpointByPtr(endpoint.get());
                } else {
                    LOG(WARNING)
                        << "QP fatal event endpoint is no longer tracked";
                }
            }
        } else if (handleContextEvent(event.event_type, false, &event)) {
            event_acked = true;
        }

        if (!event_acked) {
            ibv_ack_async_event(&event);
        }
    }
}

void WorkerPool::processContextEventForTest(ibv_event_type event_type) {
    LOG(WARNING) << "Worker: Injected context async event "
                 << ibv_event_type_str(event_type) << " for context "
                 << context_.deviceName();

    handleContextEvent(event_type, true);
}

bool WorkerPool::handleContextEvent(ibv_event_type event_type,
                                    bool injected_for_test,
                                    struct ibv_async_event *event) {
    if (event &&
        (event_type == IBV_EVENT_PORT_ERR ||
         event_type == IBV_EVENT_PORT_ACTIVE) &&
        event->element.port_num != context_.portNum())
        return false;

    if (event_type == IBV_EVENT_DEVICE_FATAL ||
        event_type == IBV_EVENT_CQ_ERR || event_type == IBV_EVENT_WQ_FATAL ||
        event_type == IBV_EVENT_PORT_ERR ||
        event_type == IBV_EVENT_LID_CHANGE) {
        if (event_type == IBV_EVENT_PORT_ERR) {
            const auto previous_deadline =
                recovery_activate_after_ns_.load(std::memory_order_relaxed);
            const int cause =
                context_disabling_event_.load(std::memory_order_relaxed);
            // A repeated DOWN may be a duplicate or follow a missed ACTIVE.
            // Keep the outage start but require stability before recovery.
            // Preserve any device/CQ failure that already owns recovery.
            if (cause != -1 &&
                (cause != IBV_EVENT_PORT_ERR || previous_deadline == 0)) {
                fast_recovery_until_ns_ = 0;
                recovery_activate_after_ns_.store(0, std::memory_order_relaxed);
                return false;
            }
            const uint64_t now = getCurrentTimeInNano();
            const bool isolated =
                !last_port_down_ns_ ||
                (now >= last_port_down_ns_ &&
                 now - last_port_down_ns_ >= kPortFlapWindowNs);
            fast_recovery_until_ns_ =
                context_.active() && isolated ? now + kShortPortOutageNs : 0;
            last_port_down_ns_ = now;
        } else {
            fast_recovery_until_ns_ = 0;
        }
        recovery_activate_after_ns_.store(0, std::memory_order_relaxed);
        // The async event now owns this context's inactive state. Clear the
        // local-WC breaker deadline so its TTL cannot resurrect a context that
        // a DEVICE_FATAL/PORT_ERR took down. Remember which event it was: the
        // 1 Hz port poll may resume only PORT_ERR.
        resetContextBreaker(false);
        context_disabling_event_.store(static_cast<int>(event_type),
                                       std::memory_order_relaxed);
        refreshPublishedLocalTopology();

        /**
         * Similar deadlock might happen if we call
         * context_.disconnectAllEndpoints() before ack the event:
         *
         * Thread A:
         *     Holding endpoint->lock_ and calling ibv_destroy_qp (if using
         * eRDMA), ibv_destroy_qp will block until the event is acked.
         *
         * Thread B (this thread):
         *     Calling endpoint->disconnect(), which blocks as endpoint->lock_
         * is held by Thread A.
         */
        if (event != nullptr) ibv_ack_async_event(event);

        auto endpoint_lifecycle_locks = context_.lockAllEndpointLifecycles();
        context_.disconnectAllEndpoints();
        LOG(INFO) << "Worker: Context " << context_.deviceName()
                  << " is now inactive due to "
                  << (injected_for_test ? "injected fatal event: "
                                        : "fatal event: ")
                  << event_type;
    } else if (event_type == IBV_EVENT_GID_CHANGE) {
        if (event != nullptr) ibv_ack_async_event(event);
        auto gid_refresh_result = refreshPublishedLocalGid();

        // refreshCurrentGid already retires invalid per-peer GID bindings.
        if (gid_refresh_result != GidRefreshResult::UNCHANGED) {
            auto endpoint_lifecycle_locks =
                context_.lockAllEndpointLifecycles();
            context_.disconnectAllEndpoints();
            LOG(INFO) << "Worker: Context " << context_.deviceName()
                      << (injected_for_test ? " injected GID refresh result="
                                            : " GID refresh result=")
                      << static_cast<int>(gid_refresh_result)
                      << ", disconnected all endpoints";
        }
        if (gid_refresh_result == GidRefreshResult::FAILED &&
            context_.dcEnabled()) {
            resetContextBreaker(false);
            refreshPublishedLocalTopology();
            scheduleContextRecovery();
        } else if (gid_refresh_result == GidRefreshResult::CHANGED &&
                   context_.dcEnabled()) {
            context_.dcContext()->clearPendingDctRecovery();
            // The refreshed GID already republishes the local DCT. Keep the
            // worker pending flag set so maybeRecoverLocalDct() can run its
            // state-aware reactivation for a context paused on DCT recovery;
            // clearing the flag directly would leave the RNIC inactive.
            maybeRecoverLocalDct(static_cast<uint64_t>(getCurrentTimeInNano()));
        }
    } else if (event_type == IBV_EVENT_PORT_ACTIVE) {
        // PORT_ACTIVE only means the link started coming back. Real mlx5/RoCE
        // data path can still reject RTR for a while after link-up, so delay
        // publishing an inactive local RNIC back to metadata.
        if (context_disabling_event_.load(std::memory_order_relaxed) !=
            IBV_EVENT_PORT_ERR) {
            scheduleContextRecovery();
        } else if (recovery_activate_after_ns_.load(
                       std::memory_order_relaxed) == 0) {
            ibv_port_state state;
            if (context_.queryPortState(&state) == 0 &&
                state == IBV_PORT_ACTIVE) {
                scheduleContextRecovery(
                    portRecoveryDelayNs(getCurrentTimeInNano()));
            } else {
                fast_recovery_until_ns_ = 0;
            }
        }
        if (event != nullptr) ibv_ack_async_event(event);
    } else {
        return false;
    }

    return true;
}

uint64_t WorkerPool::portRecoveryDelayNs(uint64_t now_ns) const {
    return now_ns >= last_port_down_ns_ && now_ns <= fast_recovery_until_ns_
               ? 0
               : kContextRecoveryDelayNs;
}

void WorkerPool::scheduleContextRecovery(uint64_t delay_ns,
                                         bool override_breaker) {
    std::lock_guard<std::mutex> lock(context_state_lock_);
    // A redundant PORT_ACTIVE on an in-service context is not recovery
    // evidence: preserve its local-WC streak and do not arm a probe that
    // could later override a new local-WC trip.
    if (context_.active()) return;
    // The 1 Hz port poll must not steal a breaker-owned pause: the port is
    // expected to still be ACTIVE while local-WC TTL recovery runs.
    if (!override_breaker && breaker_reactivate_after_ns_ != 0) return;

    // Event recovery owns this inactive period. Cancel only the breaker
    // deadline; a successful GID probe below resets the failure count.
    breaker_reactivate_after_ns_ = 0;
    uint64_t activate_after = getCurrentTimeInNano() + delay_ns;
    recovery_activate_after_ns_.store(activate_after,
                                      std::memory_order_relaxed);
    LOG(INFO) << "Worker: Context " << context_.deviceName()
              << " scheduled recovery probe after " << delay_ns / 1000000000ull
              << " seconds";
}

void WorkerPool::maybeActivateRecoveredContext() {
    uint64_t activate_after =
        recovery_activate_after_ns_.load(std::memory_order_relaxed);
    if (activate_after == 0 ||
        static_cast<uint64_t>(getCurrentTimeInNano()) < activate_after)
        return;

    if (context_disabling_event_.load(std::memory_order_relaxed) ==
        IBV_EVENT_PORT_ERR) {
        ibv_port_state state;
        if (context_.queryPortState(&state) != 0 || state != IBV_PORT_ACTIVE) {
            // Start a fresh stability window when the port is observed up
            // again.
            fast_recovery_until_ns_ = 0;
            recovery_activate_after_ns_.store(0, std::memory_order_relaxed);
            return;
        }
    }

    // Recovery probes and async events run on the same monitor thread.
    // Keep the deadline armed throughout GID I/O: event recovery still owns
    // the inactive context, and late CQEs must not arm breaker recovery.
    auto gid_refresh_result = refreshPublishedLocalGid();
    if (gid_refresh_result == GidRefreshResult::FAILED) {
        resetContextBreaker(false);
        refreshPublishedLocalTopology();
        scheduleContextRecovery();
        LOG(WARNING) << "Worker: Context " << context_.deviceName()
                     << " failed to refresh GID during recovery; "
                        "keeping inactive";
        return;
    }
    if (gid_refresh_result == GidRefreshResult::CHANGED) {
        auto endpoint_lifecycle_locks = context_.lockAllEndpointLifecycles();
        context_.disconnectAllEndpoints();
        if (context_.dcEnabled()) {
            context_.dcContext()->clearPendingDctRecovery();
            dct_recovery_pending_.store(false, std::memory_order_release);
        }
        LOG(INFO) << "Worker: Context " << context_.deviceName()
                  << " GID changed during recovery, disconnected all endpoints";
    } else if (context_.dcEnabled() &&
               dct_recovery_pending_.load(std::memory_order_acquire)) {
        const auto dct_status = context_.dcContext()->processPendingDctRecovery(
            static_cast<uint64_t>(getCurrentTimeInNano()));
        if (dct_status == DctRecoveryStatus::kRecovered ||
            dct_status == DctRecoveryStatus::kIdle) {
            dct_recovery_pending_.store(false, std::memory_order_release);
        } else {
            resetContextBreaker(false);
            refreshPublishedLocalTopology();
            if (dct_status != DctRecoveryStatus::kExhausted) {
                scheduleContextRecovery();
            } else {
                // Recovery budget is spent: disarm the expired probe so the
                // monitor loop stops re-running GID refresh and topology
                // publication while the context stays unavailable.
                recovery_activate_after_ns_.store(0, std::memory_order_relaxed);
            }
            return;
        }
    }

    resetContextBreaker(true);
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
    adaptive_congestion_control_.resetDevice();
#endif
    recovery_activate_after_ns_.store(0, std::memory_order_relaxed);
    refreshPublishedLocalTopology();
    LOG(INFO) << "Worker: Context " << context_.deviceName()
              << " is now active after recovery delay";
}

void WorkerPool::resumePausedContext() {
    if (context_.active()) return;
    if (recovery_activate_after_ns_.load(std::memory_order_relaxed) != 0)
        return;
    {
        std::lock_guard<std::mutex> lock(context_state_lock_);
        if (breaker_reactivate_after_ns_ != 0) return;
    }
    // DCT recovery owns the inactive period, including when its retry budget
    // is exhausted; do not rearm the recovery probe from the periodic poll.
    if (dct_recovery_pending_.load(std::memory_order_acquire)) return;
    // CQ_ERR / DEVICE_FATAL / WQ_FATAL / LID_CHANGE leave the same inactive
    // state, but the port is often still ACTIVE. Republishing that RNIC does
    // not rebuild the failed CQ or device, so only a missed PORT_ACTIVE is
    // eligible for this poll.
    if (context_disabling_event_.load(std::memory_order_relaxed) !=
        static_cast<int>(IBV_EVENT_PORT_ERR))
        return;

    ibv_port_state state;
    if (context_.queryPortState(&state) != 0) return;
    // Only a fully active port carries traffic. Intermediate states
    // (INIT/ARMED/ACTIVE_DEFER) mean the link is still settling, so leave
    // the context inactive and re-check on the next tick.
    if (state != IBV_PORT_ACTIVE) return;

    LOG(WARNING) << "Worker: Context " << context_.deviceName()
                 << " port reports ACTIVE without an IBV_EVENT_PORT_ACTIVE "
                    "event";
    scheduleContextRecovery(portRecoveryDelayNs(getCurrentTimeInNano()),
                            /*override_breaker=*/false);
}

bool WorkerPool::hasAvailablePeerRailAlternative(
    Transport::Slice *slice, const std::string &failed_peer_path) {
    auto peer_segment_desc =
        context_.engine().meta()->getCachedSegmentDescByID(slice->target_id);
    if (!peer_segment_desc) return false;

    int buffer_id = -1;
    for (size_t idx = 0; idx < peer_segment_desc->buffers.size(); ++idx) {
        auto &buffer = peer_segment_desc->buffers[idx];
        uint64_t buffer_start = reinterpret_cast<uint64_t>(buffer.addr);
        uint64_t buffer_end = buffer_start + buffer.length;
        if (buffer_start <= slice->rdma.dest_addr &&
            slice->rdma.dest_addr + slice->length <= buffer_end) {
            buffer_id = static_cast<int>(idx);
            break;
        }
    }
    if (buffer_id < 0) return false;

    const auto &peer_buffer = peer_segment_desc->buffers[buffer_id];
    for (size_t dev_id = 0; dev_id < peer_segment_desc->devices.size();
         ++dev_id) {
        if (!RdmaTransport::hasValidRkey(peer_segment_desc.get(), peer_buffer,
                                         static_cast<int>(dev_id))) {
            continue;
        }
        const auto &peer_path = peer_segment_desc->internedNicPath(dev_id);
        if (peer_path != failed_peer_path && isRailAvailable(peer_path)) {
            return true;
        }
    }
    return false;
}

void WorkerPool::refreshPublishedLocalTopology() {
    std::lock_guard<std::mutex> guard(context_.engine().local_desc_lock_);
    auto desc =
        context_.engine().metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    if (!desc || !context_.engine().local_topology_) return;

    auto updated_desc = std::make_shared<RdmaTransport::SegmentDesc>(*desc);
    updated_desc->topology = *context_.engine().local_topology_;
    for (const auto &context : context_.engine().context_list_) {
        if (context->active()) continue;
        updated_desc->topology.disableDevice(context->deviceName());
    }

    context_.engine().metadata_->addLocalSegment(
        LOCAL_SEGMENT_ID, updated_desc->name, std::move(updated_desc));
    int ret = context_.engine().metadata_->updateLocalSegmentDesc();
    if (ret) {
        LOG(WARNING) << "Failed to publish RDMA topology update for "
                     << context_.deviceName() << ", ret=" << ret;
    }
}

GidRefreshResult WorkerPool::refreshPublishedLocalGid() {
    std::string previous_gid;
    std::string next_gid;
    auto result = context_.refreshCurrentGid(&previous_gid, &next_gid);
    if (result == GidRefreshResult::CHANGED) {
        LOG(WARNING) << "Worker: refreshed published GID for "
                     << context_.deviceName() << ": " << previous_gid << " -> "
                     << next_gid;
    } else if (result == GidRefreshResult::UNCHANGED) {
        LOG(INFO) << "Worker: received GID change event for "
                  << context_.deviceName() << ", current GID is unchanged";
    } else {
        LOG(ERROR) << "Worker: failed to refresh published GID for "
                   << context_.deviceName()
                   << ", disconnecting endpoints to avoid stale GID reuse";
    }
    return result;
}

void WorkerPool::monitorWorker() {
    bindToSocket(numa_socket_id_);
    auto last_reset_ts = getCurrentTimeInNano();
    CqTimeoutDiagnostic cq_timeout_diagnostic;
    bool injected_port_down = false;
    while (workers_running_) {
        const int injected =
            injected_context_event_.exchange(-1, std::memory_order_relaxed);
        if (injected != -1) {
            const auto event_type = static_cast<ibv_event_type>(injected);
            if (event_type == IBV_EVENT_PORT_ERR) injected_port_down = true;
            if (event_type == IBV_EVENT_PORT_ACTIVE) injected_port_down = false;
            processContextEventForTest(event_type);
        }
        const uint64_t current_ts =
            static_cast<uint64_t>(getCurrentTimeInNano());
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        adaptive_congestion_control_.tick(current_ts);
#endif
        maybeActivateRecoveredContext();
        // Check short breaker TTLs on every loop, like GID recovery.
        maybeReactivateContext();
        maybeRecoverLocalDct(current_ts);
        if (current_ts - last_reset_ts > 1000000000ll) {
            // Drain endpoint_store_->waiting_list_ even when no new
            // insertions are happening. Without this, reclaim only runs
            // from RdmaContext::endpoint() and the waiting list grows
            // unboundedly under failure load. See issue #1845.
            context_.reclaimEndpoints();
            // Drop expired active-connect pause entries so the map doesn't grow
            // for peers that are never re-attempted after their pause lapses.
            context_.pruneConnectPause();
            active_endpoint_connect_pause.prune();
            // Safety net for a recovery event that never reached us. See
            // issue #4694; TENT's equivalent is Workers::resumePausedContexts.
            // During a simulated outage the physical port can still be up.
            if (!injected_port_down) resumePausedContext();
            last_reset_ts = current_ts;
        }

        int64_t cq_outstanding = 0;
        for (int cq_index = 0; cq_index < context_.cqCount(); ++cq_index) {
            cq_outstanding += context_.cqOutstandingCount(cq_index)->load(
                std::memory_order_relaxed);
        }
        const uint64_t processed_count =
            processed_slice_count_.load(std::memory_order_relaxed);
        const uint64_t submitted_count =
            submitted_slice_count_.load(std::memory_order_relaxed);
        const uint64_t last_poll_ts =
            last_poll_ts_ns_.load(std::memory_order_relaxed);
        const auto timeout = cq_timeout_diagnostic.observe(
            current_ts, cq_outstanding, processed_count, last_poll_ts);
        if (timeout.report) {
            LOG(ERROR)
                << "CQ completion timeout diagnostic: context="
                << context_.deviceName() << ", outstanding=" << cq_outstanding
                << ", cq_nonzero_age_ms=" << timeout.cq_nonzero_age_ms
                << ", no_progress_age_ms=" << timeout.no_progress_age_ms
                << ", poll_gap_ms=" << timeout.poll_gap_ms
                << ", last_poll_interval_ms="
                << last_poll_interval_ns_.load(std::memory_order_relaxed) /
                       1000000
                << ", max_poll_interval_ms="
                << max_poll_interval_ns_.load(std::memory_order_relaxed) /
                       1000000
                << ", submitted=" << submitted_count
                << ", processed=" << processed_count;

            if (globalConfig().track_rdma_posted_slices) {
                struct StuckGroup {
                    size_t slice_count = 0;
                    uint64_t total_bytes = 0;
                    uint64_t oldest_post_ts = 0;
                    void *sample_source_addr = nullptr;
                    uint64_t sample_dest_addr = 0;
                };
                std::unordered_map<std::string, StuckGroup> stuck_groups;
                {
                    std::lock_guard<std::mutex> lock(posted_slices_mutex_);
                    for (auto *slice : posted_slices_) {
                        auto &group = stuck_groups[slice->peerNicPath()];
                        group.slice_count++;
                        group.total_bytes += slice->length;
                        if (group.oldest_post_ts == 0 ||
                            static_cast<uint64_t>(slice->ts) <
                                group.oldest_post_ts) {
                            group.oldest_post_ts =
                                static_cast<uint64_t>(slice->ts);
                            group.sample_source_addr = slice->source_addr;
                            group.sample_dest_addr = slice->rdma.dest_addr;
                        }
                    }
                }
                for (const auto &entry : stuck_groups) {
                    const auto &group = entry.second;
                    const uint64_t oldest_age_ms =
                        group.oldest_post_ts > 0 &&
                                current_ts > group.oldest_post_ts
                            ? (current_ts - group.oldest_post_ts) / 1000000
                            : 0;
                    LOG(ERROR)
                        << "CQ stuck transfer group: context="
                        << context_.deviceName() << ", peer_nic=" << entry.first
                        << ", slices=" << group.slice_count
                        << ", bytes=" << group.total_bytes
                        << ", oldest_post_age_ms=" << oldest_age_ms
                        << ", sample_source_addr=" << group.sample_source_addr
                        << ", sample_dest_addr="
                        << reinterpret_cast<void *>(group.sample_dest_addr);
                }
            }
        }

        struct epoll_event event;
        int num_events = epoll_wait(context_.eventFd(), &event, 1, 100);
        if (num_events < 0) {
            if (errno != EWOULDBLOCK && errno != EINTR)
                PLOG(ERROR) << "Worker: epoll_wait()";
            continue;
        }

        if (num_events == 0) continue;

        if (!(event.events & EPOLLIN)) continue;

        if (event.data.fd == context_.context()->async_fd)
            doProcessContextEvents();
    }
}

void WorkerPool::markRailFailed(const std::string &peer_nic_path,
                                bool immediate_pause) {
    std::lock_guard<std::mutex> lock(rail_state_lock_);
    auto &state = rail_states_[peer_nic_path];
    uint64_t now = getCurrentTimeInNano();
    // Only errors close together are consecutive. error_count is otherwise
    // never cleared until a pause expires, so isolated failures spread over
    // hours would eventually pause a rail that is working fine.
    if (state.last_error_ns && now - state.last_error_ns > kRailErrorWindowNs)
        state.error_count = 0;
    state.last_error_ns = now;
    state.error_count++;
    if (immediate_pause && state.error_count < kRailErrorThreshold) {
        state.error_count = kRailErrorThreshold;
    }
    if (state.error_count >= kRailErrorThreshold) {
        const uint64_t rail_pause_ns =
            globalConfig().rdma_rail_pause_seconds * 1000000000ull;
        const bool newly_paused = state.pause_until_ns == 0;
        state.pause_until_ns = now + rail_pause_ns;
        if (newly_paused) {
            paused_rail_count_.fetch_add(1, std::memory_order_release);
        }
        LOG(WARNING) << "Rail paused: peer=" << peer_nic_path
                     << " error_count=" << state.error_count
                     << " pause_ms=" << rail_pause_ns / 1000000ull;
    }
}

bool WorkerPool::isRailAvailable(const std::string &peer_nic_path,
                                 RailHealthSnapshot *health) {
    if (health) *health = {};
    if (paused_rail_count_.load(std::memory_order_acquire) == 0) return true;
    std::lock_guard<std::mutex> lock(rail_state_lock_);
    // Drop every expired pause while the lock is already held. Otherwise a
    // dest that is never queried again would leave paused_rail_count_ > 0 and
    // force every later healthy-path check through this lock.
    const uint64_t now = getCurrentTimeInNano();
    int expired = 0;
    for (auto &entry : rail_states_) {
        auto &state = entry.second;
        if (state.pause_until_ns != 0 && now >= state.pause_until_ns) {
            state.error_count = 0;
            state.pause_until_ns = 0;
            ++expired;
        }
    }
    if (expired)
        paused_rail_count_.fetch_sub(expired, std::memory_order_release);

    auto it = rail_states_.find(peer_nic_path);
    if (it == rail_states_.end()) return true;
    if (health) {
        health->paused = it->second.pause_until_ns != 0;
        health->retry_after_ns =
            health->paused ? it->second.pause_until_ns - now : 0;
    }
    return it->second.pause_until_ns == 0;
}

// Unified retry logic: increment retry count and return whether retry is
// allowed
bool WorkerPool::shouldRetrySlice(Transport::Slice *slice) {
    slice->rdma.retry_cnt++;
    if (Transport::isSliceCancelled(slice)) return false;
    return slice->rdma.retry_cnt < slice->rdma.max_retry_cnt;
}

size_t WorkerPool::failCancelledSlices(SliceList &slice_list) {
    if (!Transport::BatchDesc::cancelled_batches.load(
            std::memory_order_relaxed)) {
        return 0;
    }
    auto end = std::remove_if(slice_list.begin(), slice_list.end(),
                              [](Transport::Slice *slice) {
                                  if (!Transport::isSliceCancelled(slice))
                                      return false;
                                  slice->markFailed();
                                  return true;
                              });
    const size_t dropped = slice_list.end() - end;
    if (!dropped) return 0;
    slice_list.erase(end, slice_list.end());
    processed_slice_count_.fetch_add(dropped);
    LOG_EVERY_N(WARNING, 100)
        << "Worker: dropped " << dropped << " unposted cancelled slices on "
        << context_.deviceName();
    return dropped;
}

size_t WorkerPool::failLeftoverCancelledSlices(
    SliceList &slice_list, uint64_t worker_cancel_epoch,
    std::unique_lock<std::mutex> *endpoint_lifecycle_lock) {
    if (slice_list.empty() ||
        Transport::BatchDesc::cancelEpoch() == worker_cancel_epoch) {
        return 0;
    }
    if (endpoint_lifecycle_lock && endpoint_lifecycle_lock->owns_lock()) {
        endpoint_lifecycle_lock->unlock();
    }
    return failCancelledSlices(slice_list);
}

bool WorkerPool::isLocalWcFailure(const ibv_wc &wc) {
    // IBV_WC_GENERAL_ERR is intentionally not treated as a local RNIC failure.
    // Providers use it for broad connection/path failures too, and disabling
    // the local context here can mask endpoint GID reprobe and remote rail
    // recovery paths.
    switch (wc.status) {
        case IBV_WC_LOC_LEN_ERR:
        case IBV_WC_LOC_QP_OP_ERR:
        case IBV_WC_LOC_PROT_ERR:
        case IBV_WC_MW_BIND_ERR:
        case IBV_WC_LOC_ACCESS_ERR:
#ifdef IBV_WC_LOC_RDD_VIOL_ERR
        case IBV_WC_LOC_RDD_VIOL_ERR:
#endif
#ifdef IBV_WC_LOC_EEC_OP_ERR
        case IBV_WC_LOC_EEC_OP_ERR:
#endif
#ifdef IBV_WC_LOC_EEC_STATE_ERR
        case IBV_WC_LOC_EEC_STATE_ERR:
#endif
            return true;

        default:
            return false;
    }
}

void WorkerPool::handleLocalFailure(const std::string &peer_nic_path,
                                    RdmaEndPoint *endpoint) {
    // Local completion faults can be caused by a poisoned QP/MR as well as a
    // bad RNIC. Retry this slice elsewhere, but only disable the whole context
    // after repeated local failures or an async port/device event.
    // A local WC status is direct evidence about this RNIC. Submit-side
    // all-rails-unavailable failures remain peer scoped and never contribute
    // to this counter.
    bool context_disabled = markLocalContextFailure();
    if (context_disabled) refreshPublishedLocalTopology();
    redispatch_counter_++;

    // Endpoint may also be poisoned; retire it for safety.
    if (endpoint) {
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        adaptive_congestion_control_.retireEndpoint(peer_nic_path, endpoint);
#endif
        context_.deleteEndpointByPtr(endpoint);
    }

    LOG(WARNING) << "Local-side RDMA failure detected on context "
                 << context_.deviceName() << ", peer=" << peer_nic_path;
}

}  // namespace mooncake
