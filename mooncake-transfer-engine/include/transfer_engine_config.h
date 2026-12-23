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

#ifndef TRANSFER_ENGINE_CONFIG_H_
#define TRANSFER_ENGINE_CONFIG_H_

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace mooncake {

struct AutoDiscoverConfig {
    bool enabled = false;
    // Transport hint, read whether or not auto-discovery is enabled: "efa"
    // selects EFA, and on an Ascend Direct build the hint decides between
    // Ascend Direct and the host transports. Written by setAutoDiscover(), or
    // by the protocol argument of init() when that is not empty.
    std::string protocol;
};

// The configuration of one TransferEngine (#6048): the settings an engine
// keeps for itself instead of reading them from the process-wide
// configuration (globalConfig(), which reads the MC_* environment variables
// the first time it is used). Every other setting is still process-wide.
//
// A default-constructed TransferEngineConfig holds the built-in defaults,
// which are also those of the process-wide configuration when no MC_*
// variable is set. FromEnvironment() starts from the process-wide
// configuration instead. init() checks the four notification sizes against
// the ranges defined below.
//
// This header includes neither config.h nor any RDMA header.
struct TransferEngineConfig {
    // Discover the topology and install transports in init().
    AutoDiscoverConfig auto_discover;
    // RDMA devices that topology discovery in init() may use when
    // auto_discover.enabled is set; empty adds no restriction. MC_TE_FILTERS
    // still applies to every engine on top of this.
    std::vector<std::string> whitelist_filters;

    // RDMA notifications, with the defaults of the process-wide settings of
    // the same names. On or off for the rdma and rdma_twosided transports
    // (MC_RDMA_NOTIFY_ENABLED).
    bool rdma_notify_enabled = true;
    // The next three and rdma_notify_connect_timeout_ms only concern the
    // rdma_twosided control channel; ordinary rdma uses fixed slots.
    // Receive slots and slot size in bytes (MC_RDMA_NOTIFY_RECV_COUNT, 1-4096;
    // MC_RDMA_NOTIFY_BUFFER_SIZE, 256-65536).
    std::size_t rdma_notify_recv_count = 64;
    std::size_t rdma_notify_buffer_size = 4096;
    // Cap on pending SENDs (MC_RDMA_NOTIFY_MAX_PENDING_SENDS, 1-4096).
    std::size_t rdma_notify_max_pending_sends = 64;
    // Fall back to TCP when the RDMA path is unavailable, for rdma and
    // rdma_twosided (MC_RDMA_NOTIFY_OOB_FALLBACK).
    bool rdma_notify_oob_fallback = true;
    // How long a notification waits for an in-flight rdma_twosided connect
    // to the same peer, in ms (MC_RDMA_NOTIFY_CONNECT_TIMEOUT_MS, 100-600000).
    std::uint32_t rdma_notify_connect_timeout_ms = 10000;

    // Allowed ranges of the four notification sizes above, the same as for
    // the MC_RDMA_NOTIFY_* environment variables. init() fails with
    // ERR_INVALID_ARGUMENT if a value lies outside its range.
    static constexpr std::size_t kMinRdmaNotifyRecvCount = 1;
    static constexpr std::size_t kMaxRdmaNotifyRecvCount = 4096;
    static constexpr std::size_t kMinRdmaNotifyBufferSize = 256;
    static constexpr std::size_t kMaxRdmaNotifyBufferSize = 65536;
    static constexpr std::size_t kMinRdmaNotifyMaxPendingSends = 1;
    static constexpr std::size_t kMaxRdmaNotifyMaxPendingSends = 4096;
    static constexpr std::uint32_t kMinRdmaNotifyConnectTimeoutMs = 100;
    static constexpr std::uint32_t kMaxRdmaNotifyConnectTimeoutMs = 600000;

    // The notification settings as the process-wide configuration has them
    // now; auto_discover and whitelist_filters at their defaults.
    static TransferEngineConfig FromEnvironment();
};

}  // namespace mooncake

#endif  // TRANSFER_ENGINE_CONFIG_H_
