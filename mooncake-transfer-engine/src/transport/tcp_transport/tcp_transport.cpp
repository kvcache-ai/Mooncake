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

#include "transport/tcp_transport/tcp_transport.h"

#include <bits/stdint-uintn.h>
#include <glog/logging.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <asio/ip/v6_only.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <type_traits>
#include <vector>

#include "bool_parser.h"
#include "common.h"
#include "config.h"
#include "transfer_engine.h"
#include "transfer_metadata.h"
#include "transfer_metadata_plugin.h"
#include "transport/transport.h"

#include "cuda_alike.h"

#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT) || \
    defined(USE_ASCEND_HETEROGENEOUS) || defined(USE_UBSHMEM)
#define MOONCAKE_TCP_ASCEND
#include <acl/acl.h>
#endif

namespace mooncake {
using tcpsocket = asio::ip::tcp::socket;

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
namespace {
using LaneConnectHandlerHook = void (*)() noexcept;
using LaneConnectFailureInjectionHook = bool (*)(size_t) noexcept;
using LaneRetryHandlerHook = void (*)() noexcept;
using LaneAdmissionHandlerHook = void (*)() noexcept;
using LaneObserverHook = void (*)(int, size_t, uint64_t, size_t, bool) noexcept;
using LaneFailureReasonHook = void (*)(int) noexcept;
using SessionProgressHook = int (*)(int, bool) noexcept;
using StartTransferMetadataHook = void (*)() noexcept;
using SocketOptionsObserverHook = void (*)(bool, const char*, const char*,
                                           int) noexcept;

std::mutex lane_test_hook_mutex;
LaneConnectHandlerHook lane_connect_handler_hook = nullptr;
LaneConnectFailureInjectionHook lane_connect_failure_injection_hook = nullptr;
LaneRetryHandlerHook lane_retry_handler_hook = nullptr;
LaneAdmissionHandlerHook lane_admission_handler_hook = nullptr;
LaneObserverHook lane_observer_hook = nullptr;
LaneFailureReasonHook lane_failure_reason_hook = nullptr;
SessionProgressHook session_progress_hook = nullptr;
StartTransferMetadataHook start_transfer_metadata_hook = nullptr;
SocketOptionsObserverHook socket_options_observer_hook = nullptr;
std::atomic<size_t> staging_buffer_allocation_count{0};
std::atomic<size_t> staging_device_query_count{0};
std::atomic<int> last_listener_v4_dscp{-1};
std::atomic<int> last_listener_v6_dscp{-1};

void recordListenerDscpForTest(int fd, bool is_v6) noexcept {
    int v4 = -1;
    int v6 = -1;
    int val = 0;
    socklen_t len = sizeof(val);
    if (::getsockopt(fd, IPPROTO_IP, IP_TOS, &val, &len) == 0) {
        v4 = (val >> 2) & 0x3F;
    }
    if (is_v6) {
        val = 0;
        len = sizeof(val);
        if (::getsockopt(fd, IPPROTO_IPV6, IPV6_TCLASS, &val, &len) == 0) {
            v6 = (val >> 2) & 0x3F;
        }
    }
    last_listener_v4_dscp.store(v4, std::memory_order_relaxed);
    last_listener_v6_dscp.store(v6, std::memory_order_relaxed);
}

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA) || defined(MOONCAKE_TCP_ASCEND)
void recordStagingBufferAllocationForTest() noexcept {
    staging_buffer_allocation_count.fetch_add(1, std::memory_order_relaxed);
}

void recordStagingDeviceQueryForTest() noexcept {
    staging_device_query_count.fetch_add(1, std::memory_order_relaxed);
}
#endif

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

void invokeLaneConnectHandlerHook() noexcept {
    LaneConnectHandlerHook hook;
    {
        std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
        hook = lane_connect_handler_hook;
    }
    if (hook) hook();
}

bool invokeLaneConnectFailureInjectionHook(size_t lane_id) noexcept {
    LaneConnectFailureInjectionHook hook;
    {
        std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
        hook = lane_connect_failure_injection_hook;
    }
    return hook && hook(lane_id);
}

void invokeLaneRetryHandlerHook() noexcept {
    LaneRetryHandlerHook hook;
    {
        std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
        hook = lane_retry_handler_hook;
    }
    if (hook) hook();
}

void invokeLaneAdmissionHandlerHook() noexcept {
    LaneAdmissionHandlerHook hook;
    {
        std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
        hook = lane_admission_handler_hook;
    }
    if (hook) hook();
}

void invokeLaneObserverHook(int event, size_t queue_depth,
                            uint64_t queued_bytes, size_t active_sockets,
                            bool lane_has_current) noexcept {
    LaneObserverHook hook;
    {
        std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
        hook = lane_observer_hook;
    }
    if (hook)
        hook(event, queue_depth, queued_bytes, active_sockets,
             lane_has_current);
}

void invokeLaneFailureReasonHook(int reason) noexcept {
    LaneFailureReasonHook hook;
    {
        std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
        hook = lane_failure_reason_hook;
    }
    if (hook) hook(reason);
}

int invokeSessionProgressHook(int event, bool detail) noexcept {
    SessionProgressHook hook;
    {
        std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
        hook = session_progress_hook;
    }
    return hook ? hook(event, detail) : kSessionProgressNoAction;
}

void invokeStartTransferMetadataHook() noexcept {
    StartTransferMetadataHook hook;
    {
        std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
        hook = start_transfer_metadata_hook;
    }
    if (hook) hook();
}

int readTcpSocketDscpForTest(tcpsocket& socket) noexcept {
    asio::error_code ep_ec;
    auto local_ep = socket.local_endpoint(ep_ec);
    if (ep_ec) return -1;
    const bool is_v6 = local_ep.protocol() == asio::ip::tcp::v6();
    asio::error_code remote_ec;
    auto remote_ep = socket.remote_endpoint(remote_ec);
    const bool is_v4_mapped = is_v6 && !remote_ec &&
                              remote_ep.address().is_v6() &&
                              remote_ep.address().to_v6().is_v4_mapped();
    int value = 0;
    socklen_t len = sizeof(value);
    const auto fd = socket.native_handle();
#ifdef __linux__
    if (!is_v6 || is_v4_mapped) {
        if (::getsockopt(fd, IPPROTO_IP, IP_TOS, &value, &len) == 0) {
            return (value >> 2) & 0x3F;
        }
    }
#else
    if (!is_v6) {
        if (::getsockopt(fd, IPPROTO_IP, IP_TOS, &value, &len) == 0) {
            return (value >> 2) & 0x3F;
        }
    }
    (void)is_v4_mapped;
#endif
    if (is_v6) {
        len = sizeof(value);
        if (::getsockopt(fd, IPPROTO_IPV6, IPV6_TCLASS, &value, &len) == 0) {
            return (value >> 2) & 0x3F;
        }
    }
    return -1;
}

void invokeSocketOptionsObserverHook(bool is_server,
                                     tcpsocket& socket) noexcept {
    SocketOptionsObserverHook hook;
    {
        std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
        hook = socket_options_observer_hook;
    }
    if (!hook) return;
    asio::error_code local_ec;
    auto local_ep = socket.local_endpoint(local_ec);
    asio::error_code remote_ec;
    auto remote_ep = socket.remote_endpoint(remote_ec);
    const std::string local_ip =
        local_ec ? std::string() : local_ep.address().to_string();
    const std::string remote_ip =
        remote_ec ? std::string() : remote_ep.address().to_string();
    hook(is_server, local_ip.c_str(), remote_ip.c_str(),
         readTcpSocketDscpForTest(socket));
}
}  // namespace

void tcpTransportSetLaneConnectHandlerHookForTest(
    LaneConnectHandlerHook hook) noexcept {
    std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
    lane_connect_handler_hook = hook;
}

void tcpTransportSetLaneConnectFailureInjectionHookForTest(
    LaneConnectFailureInjectionHook hook) noexcept {
    std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
    lane_connect_failure_injection_hook = hook;
}

void tcpTransportSetLaneObserverHookForTest(LaneObserverHook hook) noexcept {
    std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
    lane_observer_hook = hook;
}

void tcpTransportSetLaneRetryHandlerHookForTest(
    LaneRetryHandlerHook hook) noexcept {
    std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
    lane_retry_handler_hook = hook;
}

void tcpTransportSetLaneAdmissionHandlerHookForTest(
    LaneAdmissionHandlerHook hook) noexcept {
    std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
    lane_admission_handler_hook = hook;
}

void tcpTransportSetLaneFailureReasonHookForTest(
    LaneFailureReasonHook hook) noexcept {
    std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
    lane_failure_reason_hook = hook;
}

void tcpTransportSetSessionProgressHookForTest(
    SessionProgressHook hook) noexcept {
    std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
    session_progress_hook = hook;
}

void tcpTransportSetStartTransferMetadataHookForTest(
    StartTransferMetadataHook hook) noexcept {
    std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
    start_transfer_metadata_hook = hook;
}

void tcpTransportSetSocketOptionsObserverHookForTest(
    SocketOptionsObserverHook hook) noexcept {
    std::lock_guard<std::mutex> lock(lane_test_hook_mutex);
    socket_options_observer_hook = hook;
}

bool tcpTransportLaneTypesAreMoveOnlyForTest() noexcept {
    return std::is_move_constructible<TcpTransport::TcpWorkItem>::value &&
           !std::is_copy_constructible<TcpTransport::TcpWorkItem>::value &&
           !std::is_copy_assignable<TcpTransport::TcpWorkItem>::value &&
           std::is_move_constructible<TcpTransport::TerminalAction>::value &&
           !std::is_copy_constructible<TcpTransport::TerminalAction>::value &&
           !std::is_copy_assignable<TcpTransport::TerminalAction>::value;
}

void tcpTransportResetStagingStatsForTest() noexcept {
    staging_buffer_allocation_count.store(0, std::memory_order_relaxed);
    staging_device_query_count.store(0, std::memory_order_relaxed);
}

size_t tcpTransportStagingBufferAllocationCountForTest() noexcept {
    return staging_buffer_allocation_count.load(std::memory_order_relaxed);
}

size_t tcpTransportStagingDeviceQueryCountForTest() noexcept {
    return staging_device_query_count.load(std::memory_order_relaxed);
}

size_t tcpTransportOneShotSessionCountForTest(
    const Transport* transport) noexcept {
    const auto* tcp = dynamic_cast<const TcpTransport*>(transport);
    if (!tcp || !tcp->lane_state_) return 0;
    std::lock_guard<std::mutex> lock(tcp->lane_state_->mutex);
    return tcp->lane_state_->one_shot_sessions.size();
}
#endif

#include "tcp_transport_session_impl.h"

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
std::optional<uint8_t> tcpTransportParseDscpForTest(
    const char* value) noexcept {
    return parseOptionalTcpDscp(value);
}

bool tcpTransportParseBoolEnvForTest(const char* name, const char* value,
                                     bool default_value) noexcept {
    return parseTcpBoolEnv(name, value, default_value);
}

bool tcpTransportProbeClientSocketOptionsForTest(
    const char* target_ip, uint16_t port, const char* bind_src_ip,
    std::optional<uint8_t> dscp, int* out_v4_dscp, int* out_v6_dscp,
    std::string* out_local_ip, int* out_bind_no_port = nullptr) noexcept {
    try {
        asio::io_context ioc;
        asio::ip::tcp::resolver resolver(ioc);
        asio::error_code ec;
        auto results = resolver.resolve(target_ip, std::to_string(port), ec);
        if (ec) return false;
        std::optional<asio::ip::address> src;
        if (bind_src_ip && bind_src_ip[0] != '\0') {
            auto a = asio::ip::make_address(bind_src_ip, ec);
            if (ec) return false;
            src = a;
        }
        auto attempts = buildConnectAttempts(results, src);
        if (attempts.empty()) return false;
        tcpsocket sock(ioc);
        bool connected = false;
        for (const auto& attempt : attempts) {
            std::string stage;
            std::string warn;
            if (!openAndPrepareClientSocket(sock, attempt.target,
                                            attempt.bind_src, dscp, ec, &stage,
                                            &warn)) {
                continue;
            }
            sock.connect(attempt.target, ec);
            if (!ec) {
                connected = true;
                break;
            }
            asio::error_code close_ec;
            sock.close(close_ec);
        }
        if (!connected) return false;
        if (out_local_ip) {
            asio::error_code ep_ec;
            auto lep = sock.local_endpoint(ep_ec);
            *out_local_ip = ep_ec ? std::string() : lep.address().to_string();
        }
        const auto fd = sock.native_handle();
        if (out_v4_dscp) {
            int v = 0;
            socklen_t len = sizeof(v);
            *out_v4_dscp = (::getsockopt(fd, IPPROTO_IP, IP_TOS, &v, &len) == 0)
                               ? ((v >> 2) & 0x3F)
                               : -1;
        }
        if (out_v6_dscp) {
            int v = 0;
            socklen_t len = sizeof(v);
            *out_v6_dscp =
                (::getsockopt(fd, IPPROTO_IPV6, IPV6_TCLASS, &v, &len) == 0)
                    ? ((v >> 2) & 0x3F)
                    : -1;
        }
        if (out_bind_no_port) {
#ifdef IP_BIND_ADDRESS_NO_PORT
            int v = 0;
            socklen_t len = sizeof(v);
            *out_bind_no_port =
                (::getsockopt(fd, IPPROTO_IP, IP_BIND_ADDRESS_NO_PORT, &v,
                              &len) == 0)
                    ? v
                    : -1;
#else
            *out_bind_no_port = -1;
#endif
        }
        asio::error_code close_ec;
        sock.close(close_ec);
        return true;
    } catch (...) {
        return false;
    }
}

void tcpTransportGetLastListenerDscpForTest(int* out_v4_dscp,
                                            int* out_v6_dscp) noexcept {
    if (out_v4_dscp) {
        *out_v4_dscp = last_listener_v4_dscp.load(std::memory_order_relaxed);
    }
    if (out_v6_dscp) {
        *out_v6_dscp = last_listener_v6_dscp.load(std::memory_order_relaxed);
    }
}
#endif

namespace {
constexpr size_t kMaxTcpLanesPerPeer = 16;

size_t parseBoundedTcpSetting(const char* name, const char* value,
                              size_t default_value, size_t minimum,
                              size_t maximum) {
    if (!value) return default_value;

    const std::string text(value);
    size_t parsed = 0;
    bool valid = !text.empty();
    for (char c : text) {
        if (c < '0' || c > '9') {
            valid = false;
            break;
        }
        const size_t digit = static_cast<size_t>(c - '0');
        if (parsed > (maximum - digit) / size_t(10)) {
            valid = false;
            break;
        }
        parsed = parsed * 10 + digit;
    }
    if (valid && parsed >= minimum && parsed <= maximum) return parsed;

    LOG(WARNING) << "Invalid " << name << " value: " << text
                 << ", using default " << default_value;
    return default_value;
}

bool validateTcpAddress(const std::shared_ptr<TransferMetadata>& metadata,
                        uint64_t addr, uint64_t size) {
    if (size == 0 || addr + size < addr) return false;

    auto desc = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    if (!desc) return false;
    for (const auto& buffer : desc->buffers) {
        if (buffer.addr + buffer.length < buffer.addr) continue;
        if (buffer.addr <= addr && addr + size <= buffer.addr + buffer.length)
            return true;
    }
    return false;
}
}  // namespace

TcpTransport::TcpTransport()
    : context_(nullptr),
      running_(false),
      lane_state_(std::make_shared<ConnectionLaneState>()) {
    if (getenv("MC_TCP_ENABLE_CONNECTION_POOL") != nullptr) {
        std::string val(getenv("MC_TCP_ENABLE_CONNECTION_POOL"));
        std::transform(val.begin(), val.end(), val.begin(),
                       [](unsigned char c) -> char { return std::tolower(c); });
        if (val == "0" || val == "false" || val == "no") {
            enable_connection_pool_ = false;
        } else {
            enable_connection_pool_ = true;
        }
    }

    constexpr size_t kDefaultLanesPerPeer = 4;
    constexpr size_t kDefaultQueuedTransfersPerPeer = 65535;
    constexpr size_t kMaxQueuedTransfersPerPeer = 1048576;
    constexpr size_t kDefaultPendingAdmissionsPerPeer = 65535;
    constexpr size_t kMaxPendingAdmissionsPerPeer = 1048576;
    constexpr size_t kDefaultAdmissionTimeoutMs = 1000;
    constexpr size_t kMaxAdmissionTimeoutMs = 600000;

    const char* lanes_env = getenv("MC_TCP_LANES_PER_PEER");
    if (lanes_env) {
        lane_state_->lanes_per_peer = parseBoundedTcpSetting(
            "MC_TCP_LANES_PER_PEER", lanes_env, kDefaultLanesPerPeer, 1,
            kMaxTcpLanesPerPeer);
    } else {
        const char* deprecated_env = getenv("MC_TCP_MAX_CONNECTIONS_PER_PEER");
        if (deprecated_env) {
            LOG(WARNING) << "MC_TCP_MAX_CONNECTIONS_PER_PEER is deprecated; "
                            "use MC_TCP_LANES_PER_PEER";
            lane_state_->lanes_per_peer = parseBoundedTcpSetting(
                "MC_TCP_MAX_CONNECTIONS_PER_PEER", deprecated_env,
                kDefaultLanesPerPeer, 1, kMaxTcpLanesPerPeer);
        }
    }

    lane_state_->max_queued_transfers_per_peer = parseBoundedTcpSetting(
        "MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER",
        getenv("MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER"),
        kDefaultQueuedTransfersPerPeer, 1, kMaxQueuedTransfersPerPeer);
    lane_state_->max_pending_admissions_per_peer = parseBoundedTcpSetting(
        "MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER",
        getenv("MC_TCP_MAX_PENDING_ADMISSIONS_PER_PEER"),
        kDefaultPendingAdmissionsPerPeer, 1, kMaxPendingAdmissionsPerPeer);
    if (const char* queued_bytes_env =
            getenv("MC_TCP_MAX_QUEUED_BYTES_PER_PEER")) {
        lane_state_->max_queued_bytes_per_peer = parseBoundedTcpSetting(
            "MC_TCP_MAX_QUEUED_BYTES_PER_PEER", queued_bytes_env,
            /*default_value=*/0, /*minimum=*/0,
            std::numeric_limits<size_t>::max());
    }
    lane_state_->admission_timeout =
        std::chrono::milliseconds(parseBoundedTcpSetting(
            "MC_TCP_ADMISSION_TIMEOUT_MS",
            getenv("MC_TCP_ADMISSION_TIMEOUT_MS"), kDefaultAdmissionTimeoutMs,
            1, kMaxAdmissionTimeoutMs));

    constexpr size_t kDefaultNumIoThreads = 1;
    constexpr size_t kMaxNumIoThreads = 32;
    num_io_threads_ = parseBoundedTcpSetting(
        "MC_NUM_TCP_IO_THREADS", getenv("MC_NUM_TCP_IO_THREADS"),
        kDefaultNumIoThreads, 1, kMaxNumIoThreads);

    enable_bind_src_ = parseTcpBoolEnv("MC_TCP_ENABLE_BIND_SRC",
                                       getenv("MC_TCP_ENABLE_BIND_SRC"), false);
    dscp_ = parseOptionalTcpDscp(getenv("MC_TCP_DSCP"));
    lane_state_->dscp = dscp_;
}

TcpTransport::~TcpTransport() {
    shutdownConnectionLanes();

    if (context_) {
        delete context_;
        context_ = nullptr;
    }

    metadata_->removeSegmentDesc(local_server_name_);
}

int TcpTransport::startHandshakeDaemon() {
    return metadata_->startHandshakeDaemon(nullptr,
                                           metadata_->localRpcMeta().rpc_port,
                                           metadata_->localRpcMeta().sockfd);
}

int TcpTransport::install(std::string& local_server_name,
                          std::shared_ptr<TransferMetadata> meta,
                          std::shared_ptr<Topology> topo) {
    metadata_ = meta;
    local_server_name_ = local_server_name;
    io_pool_ = std::make_unique<TcpIoPool>(num_io_threads_);

    if (enable_bind_src_) {
        const auto& rpc_meta = metadata_->localRpcMeta();
        if (rpc_meta.ip_auto_selected) {
            LOG(WARNING)
                << "TcpTransport: MC_TCP_ENABLE_BIND_SRC is using auto-selected"
                   " local address '"
                << rpc_meta.ip_or_host_name
                << "' because MC_TCP_BIND_ADDRESS is unset under the new RPC"
                   " mapping; set MC_TCP_BIND_ADDRESS per rank on multi-NIC"
                   " hosts to avoid collapsing onto a single interface";
        }
        asio::ip::address resolved_addr;
        std::string resolve_error;
        if (!resolveBindSrcAddress(io_pool_->context(0),
                                   rpc_meta.ip_or_host_name, resolved_addr,
                                   resolve_error)) {
            LOG(ERROR) << "TcpTransport: MC_TCP_ENABLE_BIND_SRC failed to "
                          "validate bindable local source address: "
                       << resolve_error;
            return -1;
        }
        bind_src_addr_ = resolved_addr;
        {
            std::lock_guard<std::mutex> lock(lane_state_->mutex);
            lane_state_->bind_src_addr = bind_src_addr_;
        }
        LOG(INFO) << "TcpTransport: egress source binding enabled on "
                  << bind_src_addr_->to_string();
    }

    // The listener finds its port by binding candidates from the configured
    // range. Probing a port with another socket first would leave it free
    // between the probe and the bind.
    constexpr int kMaxListenAttempts = 500;
    const int min_port = globalConfig().rpc_min_port;
    const int max_port = globalConfig().rpc_max_port;
    int tcp_port = 0;
    std::error_code listen_error;
    for (int attempt = 0; attempt < kMaxListenAttempts && !context_;
         ++attempt) {
        tcp_port = min_port + SimpleRandom::Get().next(max_port - min_port + 1);
        auto context = std::make_unique<TcpContext>(
            *io_pool_, tcp_port,
            [meta](uint64_t addr, uint64_t size) {
                return validateTcpAddress(meta, addr, size);
            },
            dscp_);
        listen_error = context->listenError();
        if (!listen_error) context_ = context.release();
    }
    if (!context_) {
        LOG(ERROR) << "TcpTransport: unable to find available tcp port for "
                      "data transmission in ["
                   << min_port << ", " << max_port
                   << "]: " << listen_error.message();
        return -1;
    }

    int ret = allocateLocalSegmentID(tcp_port);
    if (ret) {
        LOG(ERROR) << "TcpTransport: cannot allocate local segment";
        return -1;
    }

    ret = startHandshakeDaemon();
    if (ret) {
        LOG(ERROR) << "TcpTransport: cannot start handshake daemon";
        return -1;
    }

    ret = metadata_->updateLocalSegmentDesc();
    if (ret) {
        LOG(ERROR) << "TcpTransport: cannot publish segments, "
                      "check the availability of metadata storage";
        return -1;
    }

    LOG(INFO) << "TcpTransport: listen on port " << tcp_port;
    lane_runtime_ = std::make_shared<ConnectionLaneRuntime>(*io_pool_);
    lane_state_->runtime = lane_runtime_;
    running_ = true;
    // Shard 0 owns the acceptor; arm (and re-arm after a restart) doAccept on
    // its own thread. Other shards just drain their io_context.
    io_pool_->start([this](size_t shard) {
        if (shard == 0) context_->doAccept();
    });
    LOG(INFO) << "TcpTransport: I/O pool started with " << num_io_threads_
              << " thread(s)";
    return 0;
}

int TcpTransport::allocateLocalSegmentID(int tcp_data_port) {
    auto desc = metadata_->getSegmentDesc(local_server_name_);
    if (!desc) desc = std::make_shared<SegmentDesc>();
    desc->name = local_server_name_;
#ifdef ENABLE_MULTI_PROTOCOL
    if (!desc->protocol.empty()) desc->protocol += ",";
    desc->protocol += "tcp";
#else
    desc->protocol = "tcp";
#endif
    desc->tcp_data_host = metadata_->localRpcMeta().ip_or_host_name;
    desc->tcp_data_port = tcp_data_port;
    // Advertise acknowledged framing (#2086); initiators fall back to v1
    // against descriptors that do not carry the field.
    desc->tcp_proto_version = 2;
    metadata_->addLocalSegment(LOCAL_SEGMENT_ID, local_server_name_,
                               std::move(desc));
    return 0;
}

int TcpTransport::registerLocalMemory(void* addr, size_t length,
                                      const std::string& location,
                                      bool remote_accessible,
                                      bool update_metadata) {
    (void)remote_accessible;
    BufferDesc buffer_desc;
    buffer_desc.name = local_server_name_;
    buffer_desc.addr = (uint64_t)addr;
    buffer_desc.length = length;
#ifdef ENABLE_MULTI_PROTOCOL
    buffer_desc.protocol = "tcp";
#endif
    return metadata_->addLocalMemoryBuffer(buffer_desc, update_metadata);
}

int TcpTransport::unregisterLocalMemory(void* addr, bool update_metadata) {
    // Remove only the descs this transport published. Under multi-protocol
    // the protocol field is authoritative; otherwise ours are the entries
    // without a serialized IPC handle.
    static const std::function<bool(const BufferDesc&)> own_desc =
        [](const BufferDesc& desc) {
#ifdef ENABLE_MULTI_PROTOCOL
            return desc.protocol == "tcp";
#else
            return desc.shm_name.empty();
#endif
        };
    return metadata_->removeLocalMemoryBuffer(addr, own_desc, update_metadata);
}

int TcpTransport::registerLocalMemoryBatch(
    const std::vector<Transport::BufferEntry>& buffer_list,
    const std::string& location) {
    for (auto& buffer : buffer_list) {
        int ret = registerLocalMemory(buffer.addr, buffer.length, location,
                                      true, false);
        if (ret) return ret;
    }
    return metadata_->updateLocalSegmentDesc();
}

int TcpTransport::unregisterLocalMemoryBatch(
    const std::vector<void*>& addr_list) {
    int first_error = 0;
    for (auto& addr : addr_list) {
        int ret = unregisterLocalMemory(addr, false);
        if (ret && !first_error) first_error = ret;
    }
    int metadata_ret = metadata_->updateLocalSegmentDesc();
    return first_error ? first_error : metadata_ret;
}

Status TcpTransport::getTransferStatus(BatchID batch_id, size_t task_id,
                                       TransferStatus& status) {
    auto& batch_desc = *((BatchDesc*)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    if (task_id >= task_count) {
        return Status::InvalidArgument(
            "TcpTransport::getTransportStatus invalid argument, batch id: " +
            std::to_string(batch_id));
    }
    auto& task = batch_desc.task_list[task_id];
    uint64_t success_slice_count =
        __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
    uint64_t failed_slice_count =
        __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
    // Acquire completion counters before reading the bytes they publish.
    status.transferred_bytes =
        __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
    if (success_slice_count + failed_slice_count == task.slice_count) {
        if (failed_slice_count) {
            status.s = TransferStatusEnum::FAILED;
        } else {
            status.s = TransferStatusEnum::COMPLETED;
        }
        task.is_finished = true;
    } else {
        status.s = TransferStatusEnum::WAITING;
    }
    return Status::OK();
}

Status TcpTransport::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries) {
    auto& batch_desc = *((BatchDesc*)(batch_id));
    if (batch_desc.task_list.size() + entries.size() > batch_desc.batch_size) {
        LOG(ERROR) << "TcpTransport: Exceed the limitation of current batch's "
                      "capacity";
        return Status::InvalidArgument(
            "TcpTransport: Exceed the limitation of capacity, batch id: " +
            std::to_string(batch_id));
    }

    size_t task_id = batch_desc.task_list.size();
    batch_desc.task_list.resize(task_id + entries.size());

    for (auto& request : entries) {
        TransferTask& task = batch_desc.task_list[task_id];
        ++task_id;
        // Match every sibling transport: attach the batch so completion
        // callbacks pin the BatchDesc and publish into finishIfComplete.
        task.batch_id = batch_id;
        startTransfer(prepareTransfer(&task, request));
    }

    return Status::OK();
}

Status TcpTransport::submitTransferTask(
    const std::vector<TransferTask*>& task_list) {
    for (size_t i = 0; i < task_list.size();) {
        auto* task = task_list[i];
        assert(task && task->request);
        const auto group_id = task->request->task_group_id;
        if (group_id == TransferRequest::kNoTaskGroup) {
            startTransfer(prepareTransfer(task, *task->request));
            ++i;
            continue;
        }

        std::vector<Slice*> slices;
        do {
            task = task_list[i];
            assert(task && task->request);
            for (size_t j = 0; j < task->request_count; ++j)
                slices.push_back(prepareTransfer(task, task->request[j]));
            ++i;
        } while (i < task_list.size() && task_list[i]->request &&
                 task_list[i]->request->task_group_id == group_id &&
                 task_list[i - 1]->request + task_list[i - 1]->request_count ==
                     task_list[i]->request);
        startTransferSequence(std::move(slices));
    }
    return Status::OK();
}

Status TcpTransport::submitTransferTaskGroup(
    const std::vector<TransferTask*>& task_list) {
    std::vector<Slice*> slices;
    slices.reserve(task_list.size());
    for (auto* task : task_list) {
        assert(task && task->request);
        for (size_t j = 0; j < task->request_count; ++j)
            slices.push_back(prepareTransfer(task, task->request[j]));
    }
    startTransferSequence(std::move(slices));
    return Status::OK();
}

Transport::Slice* TcpTransport::prepareTransfer(
    TransferTask* task, const TransferRequest& request) {
    task->total_bytes += request.length;
    Slice* slice = getSliceCache().allocate();
    slice->source_addr = static_cast<char*>(request.source);
    slice->length = request.length;
    slice->opcode = request.opcode;
    slice->tcp.dest_addr = request.target_offset;
    slice->task = task;
    slice->target_id = request.target_id;
    slice->status = Slice::PENDING;
    slice->ts = 0;
    task->slice_list.push_back(slice);
    __sync_fetch_and_add(&task->slice_count, 1);
    return slice;
}

void TcpTransport::startTransferSequence(std::vector<Slice*> slices) {
    struct Sequence {
        std::mutex mutex;
        std::vector<Slice*> slices;
        size_t next = 0;
        bool advancing = false;
        bool resume_requested = false;
    };

    auto sequence = std::make_shared<Sequence>();
    sequence->slices = std::move(slices);

    auto advance = std::make_shared<std::function<void()>>();
    std::weak_ptr<std::function<void()>> weak_advance = advance;

    *advance = [this, sequence, weak_advance]() {
        auto advance = weak_advance.lock();
        if (!advance) return;

        {
            std::lock_guard<std::mutex> lock(sequence->mutex);
            if (sequence->next == sequence->slices.size()) return;
            if (sequence->advancing) {
                sequence->resume_requested = true;
                return;
            }
            sequence->advancing = true;
        }

        while (true) {
            Slice* slice = nullptr;
            bool has_more = false;
            {
                std::lock_guard<std::mutex> lock(sequence->mutex);
                if (sequence->next == sequence->slices.size()) {
                    sequence->advancing = false;
                    return;
                }
                slice = sequence->slices[sequence->next++];
                has_more = sequence->next < sequence->slices.size();
                sequence->resume_requested = false;
            }

            std::function<void()> continuation;
            if (has_more) {
                continuation = [advance]() { (*advance)(); };
            }

            // startTransfer may fail synchronously (including during shutdown).
            // The trampoline above turns a synchronous continuation into
            // another loop iteration rather than recursive calls. For an
            // asynchronous completion, this invocation returns and the
            // continuation becomes the next runner.
            startTransfer(slice, std::move(continuation), true);

            {
                std::lock_guard<std::mutex> lock(sequence->mutex);
                if (!sequence->resume_requested) {
                    sequence->advancing = false;
                    return;
                }
            }
        }
    };

    (*advance)();
}

std::shared_ptr<asio::ip::tcp::socket> TcpTransport::getConnection(
    const std::string& host, uint16_t port) {
    // The reusable path is owned by fixed connection lanes. This helper is
    // only for the connection-pool-disabled one-shot path.
    try {
        asio::ip::tcp::resolver resolver(context_->io_context);
        auto endpoint_iterator = resolver.resolve(host, std::to_string(port));
        auto socket_ptr =
            std::make_shared<asio::ip::tcp::socket>(context_->io_context);
        if (bind_src_addr_.has_value() || dscp_.has_value()) {
            auto attempts =
                buildConnectAttempts(endpoint_iterator, bind_src_addr_);
            if (attempts.empty()) {
                LOG(ERROR) << "TcpTransport::getConnection found no endpoints "
                              "matching local source address family for "
                           << host << ":" << port;
                return nullptr;
            }
            asio::error_code last_ec;
            std::string last_stage;
            std::string last_src;
            bool connected = false;
            for (const auto& attempt : attempts) {
                std::string dscp_warning;
                last_src = attempt.bind_src ? attempt.bind_src->to_string()
                                            : std::string("auto");
                if (!openAndPrepareClientSocket(
                        *socket_ptr, attempt.target, attempt.bind_src, dscp_,
                        last_ec, &last_stage, &dscp_warning)) {
                    logTcpDscpWarningRateLimited(dscp_warning);
                    continue;
                }
                logTcpDscpWarningRateLimited(dscp_warning);
                socket_ptr->connect(attempt.target, last_ec);
                if (!last_ec) {
                    connected = true;
                    break;
                }
                last_stage = "connect";
                asio::error_code close_ec;
                socket_ptr->close(close_ec);
            }
            if (!connected) {
                LOG(ERROR) << "TcpTransport::getConnection failed during "
                           << last_stage << " (src=" << last_src << ") to "
                           << host << ":" << port
                           << ". Error: " << last_ec.message();
                return nullptr;
            }
        } else {
            asio::connect(*socket_ptr, endpoint_iterator);
        }
        socket_ptr->set_option(asio::ip::tcp::no_delay(true));
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
        invokeSocketOptionsObserverHook(false, *socket_ptr);
#endif
        return socket_ptr;
    } catch (std::exception& e) {
        LOG(ERROR)
            << "TcpTransport::getConnection failed to create connection to "
            << host << ":" << port << ". Error: " << e.what();
        return nullptr;
    }
}

#include "tcp_transport_lane_impl.h"

void TcpTransport::startTransfer(Slice* slice,
                                 std::function<void()> continuation,
                                 bool reuse_connection) {
    auto finish = [slice, &continuation](TransferStatusEnum status) mutable {
        if (status == TransferStatusEnum::COMPLETED)
            slice->markSuccess();
        else
            slice->markFailed();
        if (continuation) {
            auto next = std::move(continuation);
            next();
        }
    };

    auto desc = metadata_->getSegmentDescByID(slice->target_id);
    if (!desc) {
        LOG(ERROR) << "TcpTransport::startTransfer failed to get segment "
                      "description for target_id: "
                   << slice->target_id;
        finish(TransferStatusEnum::FAILED);
        return;
    }

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
    invokeStartTransferMetadataHook();
#endif

    if (desc->tcp_data_host.empty()) {
        LOG(ERROR) << "TcpTransport::startTransfer found no TCP data host for "
                      "segment name: "
                   << desc->name;
        finish(TransferStatusEnum::FAILED);
        return;
    }

    // Zero-length requests are complete by definition. v1 reported them
    // COMPLETED while the server silently rejected size==0 in address
    // validation; preserve that outcome without a round trip.
    if (slice->length == 0) {
        finish(TransferStatusEnum::COMPLETED);
        return;
    }

    const ConnectionKey key{desc->tcp_data_host,
                            static_cast<uint16_t>(desc->tcp_data_port)};
    const bool use_v2 = desc->tcp_proto_version >= 2 && !forceLegacyTcpProto();
    TcpWorkItem work(slice, use_v2, std::move(continuation));

    // Scatter task groups request reuse even when the general pool setting is
    // disabled. Fixed lanes provide the same serial socket reuse without
    // reviving the old unbounded dynamic pool.
    if (enable_connection_pool_ || reuse_connection) {
        enqueuePooledTransfer(desc->name, key, std::move(work));
        return;
    }

    if (!context_ || !lane_state_) {
        failWorkItem(std::move(work), WorkFailureReason::RUNTIME_UNAVAILABLE,
                     lane_state_ ? lane_state_->failure_counters : nullptr);
        return;
    }
    bool shutting_down = false;
    {
        std::lock_guard<std::mutex> state_lock(lane_state_->mutex);
        shutting_down = lane_state_->shutting_down;
    }
    if (shutting_down) {
        failWorkItem(std::move(work), WorkFailureReason::SHUTDOWN,
                     lane_state_->failure_counters);
        return;
    }

    // Preserve the connection-pool-disabled synchronous one-shot path.
    auto socket = getConnection(key.host, key.port);
    if (!socket) {
        LOG(ERROR) << "TcpTransport::startTransfer failed to get connection to "
                   << key.host << ":" << key.port;
        failWorkItem(std::move(work), WorkFailureReason::CONNECT_FAILED,
                     lane_state_->failure_counters);
        return;
    }
    startTransferWithSocket(std::move(work), std::move(socket));
}

void TcpTransport::startTransferWithSocket(
    TcpWorkItem work, std::shared_ptr<asio::ip::tcp::socket> socket) noexcept {
    const auto state = lane_state_;
    void* const source_addr = work.slice->source_addr;
    const uint64_t dest_addr = work.slice->tcp.dest_addr;
    const size_t length = work.slice->length;
    const TransferRequest::OpCode opcode = work.slice->opcode;
    const SegmentID target_id = work.slice->target_id;
    const bool use_v2 = work.use_v2;

    // Executor-only terminal handler: runs on entry->executor (shard 0),
    // serialized with initiation and shutdown cancellation posts.
    auto finish_on_executor = [](const std::shared_ptr<ConnectionLaneState>& st,
                                 const std::shared_ptr<OneShotSession>& ent,
                                 TransferStatusEnum status) noexcept {
        {
            std::lock_guard<std::mutex> state_lock(st->mutex);
            st->one_shot_sessions.erase(ent);
        }
        std::optional<TcpWorkItem> completed;
        std::shared_ptr<ClientSession> active_session;
        std::shared_ptr<asio::ip::tcp::socket> active_socket;
        bool was_cancelled = false;
        {
            std::lock_guard<std::mutex> lock(ent->mutex);
            was_cancelled = ent->cancelled;
            if (ent->work.has_value()) {
                completed.emplace(std::move(*ent->work));
                ent->work.reset();
            }
            active_session = std::move(ent->session);
            active_socket = std::move(ent->socket);
        }
        if (active_session && status != TransferStatusEnum::COMPLETED) {
            active_session->cancel();
        }
        closeSocketNoThrow(active_socket);
        if (completed.has_value()) {
            if (status == TransferStatusEnum::COMPLETED) {
                completeTerminalAction(
                    TerminalAction(std::move(*completed), status, false));
            } else {
                failWorkItem(std::move(*completed),
                             was_cancelled ? WorkFailureReason::SHUTDOWN
                                           : WorkFailureReason::SESSION_FAILED,
                             st->failure_counters);
            }
        }
    };

    std::shared_ptr<OneShotSession> entry;
    bool registered = false;
    auto fail_on_caller = [&]() noexcept {
        if (!entry) {
            closeSocketNoThrow(socket);
            if (work.slice) {
                failWorkItem(std::move(work), WorkFailureReason::SESSION_FAILED,
                             state->failure_counters);
            }
            return;
        }
        bool owns_socket = !registered;
        if (registered) {
            std::lock_guard<std::mutex> state_lock(state->mutex);
            owns_socket = !state->shutting_down;
            state->one_shot_sessions.erase(entry);
        }
        std::optional<TcpWorkItem> failed;
        std::shared_ptr<asio::ip::tcp::socket> failed_socket;
        {
            std::lock_guard<std::mutex> lock(entry->mutex);
            if (entry->work.has_value()) {
                failed.emplace(std::move(*entry->work));
                entry->work.reset();
            }
            if (owns_socket) failed_socket = std::move(entry->socket);
        }
        if (owns_socket) closeSocketNoThrow(failed_socket);
        if (failed.has_value()) {
            failWorkItem(std::move(*failed),
                         owns_socket ? WorkFailureReason::SESSION_FAILED
                                     : WorkFailureReason::SHUTDOWN,
                         state->failure_counters);
        }
    };

    try {
        auto executor = socket->get_executor();
        // Note: this non-default unpooled path acquires the shared
        // ConnectionLaneState::mutex to register and remove each one-shot
        // session so shutdownConnectionLanes() cancels in-flight unpooled
        // transfers cleanly while keeping supportsParallelBatchSubmit() safe
        // under concurrent submissions.
        {
            std::lock_guard<std::mutex> state_lock(state->mutex);
            if (!state->shutting_down) {
                entry = std::make_shared<OneShotSession>(executor, socket,
                                                         std::move(work));
                state->one_shot_sessions.insert(entry);
                registered = true;
            }
        }
        if (!registered) {
            closeSocketNoThrow(socket);
            failWorkItem(std::move(work), WorkFailureReason::SHUTDOWN,
                         state->failure_counters);
            return;
        }

        // Dispatch initiation onto the socket's io_context thread so
        // ClientSession::writeHeader() and its progress deadline timer stay
        // serialized with async completion handlers, matching startLaneSession.
        // Constructing ClientSession on the executor with a weak_ptr to
        // OneShotSession avoids any strong reference cycle.
        asio::dispatch(executor, [state, entry, finish_on_executor, source_addr,
                                  dest_addr, length, opcode, target_id,
                                  use_v2]() noexcept {
            std::shared_ptr<ClientSession> session;
            bool failed = false;
            {
                std::lock_guard<std::mutex> lock(entry->mutex);
                if (entry->cancelled || !entry->work.has_value() ||
                    !entry->socket) {
                    return;
                }
                try {
                    std::weak_ptr<OneShotSession> weak_entry(entry);
                    session = std::make_shared<ClientSession>(
                        entry->socket, use_v2,
                        [state, weak_entry, finish_on_executor](
                            TransferStatusEnum status, bool) noexcept {
                            if (auto ent = weak_entry.lock()) {
                                finish_on_executor(state, ent, status);
                            }
                        });
                    entry->session = session;
                } catch (const std::exception& e) {
                    LOG(ERROR) << "TcpTransport::startTransfer encountered an "
                                  "exception. Slice details - source_addr: "
                               << source_addr << ", length: " << length
                               << ", opcode: " << (int)opcode
                               << ", target_id: " << target_id
                               << ". Exception: " << e.what();
                    failed = true;
                } catch (...) {
                    LOG(ERROR) << "TcpTransport::startTransfer encountered an "
                                  "unknown exception. Slice details - "
                                  "source_addr: "
                               << source_addr << ", length: " << length
                               << ", opcode: " << (int)opcode
                               << ", target_id: " << target_id;
                    failed = true;
                }
            }
            if (!failed && session) {
                // Invoke initiate() after releasing entry->mutex so even a
                // synchronous terminal callback into finish_on_executor cannot
                // re-enter entry->mutex. Shutdown's cancel runs on this same
                // executor, so it cannot race with initiate() here.
                try {
                    session->initiate(source_addr, dest_addr, length, opcode);
                } catch (const std::exception& e) {
                    LOG(ERROR) << "TcpTransport::startTransfer encountered an "
                                  "exception. Slice details - source_addr: "
                               << source_addr << ", length: " << length
                               << ", opcode: " << (int)opcode
                               << ", target_id: " << target_id
                               << ". Exception: " << e.what();
                    failed = true;
                } catch (...) {
                    LOG(ERROR) << "TcpTransport::startTransfer encountered an "
                                  "unknown exception. Slice details - "
                                  "source_addr: "
                               << source_addr << ", length: " << length
                               << ", opcode: " << (int)opcode
                               << ", target_id: " << target_id;
                    failed = true;
                }
            }
            if (failed) {
                finish_on_executor(state, entry, TransferStatusEnum::FAILED);
            }
        });
    } catch (const std::exception& e) {
        LOG(ERROR) << "TcpTransport::startTransfer encountered an exception. "
                      "Slice details - source_addr: "
                   << source_addr << ", length: " << length
                   << ", opcode: " << (int)opcode
                   << ", target_id: " << target_id
                   << ". Exception: " << e.what();
        fail_on_caller();
    } catch (...) {
        LOG(ERROR) << "TcpTransport::startTransfer encountered an unknown "
                      "exception. Slice details - source_addr: "
                   << source_addr << ", length: " << length
                   << ", opcode: " << (int)opcode
                   << ", target_id: " << target_id;
        fail_on_caller();
    }
}

}  // namespace mooncake
