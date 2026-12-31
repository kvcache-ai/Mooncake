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

#ifndef TENT_TYPES_H
#define TENT_TYPES_H

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace mooncake {
namespace tent {

using BatchID = uint64_t;
using SegmentID = uint64_t;

// QoS priority levels
static constexpr uint8_t PRIO_HIGH = 0;
static constexpr uint8_t PRIO_MEDIUM = 1;
static constexpr uint8_t PRIO_LOW = 2;

struct Notification {
    std::string name;
    std::string msg;
};

#ifndef LOCAL_SEGMENT_ID
#define LOCAL_SEGMENT_ID (0ull)
#endif

enum TransportType : int {
    UNSPEC = 0,
    RDMA,
    MNNVL,
    SHM,
    NVLINK,
    GDS,
    IOURING,
    TCP,
    AscendDirect,
    SUNRISE_LINK,
    TPU,
    UB,
    MPCOMM,
    HP_TCP,
    XPU,
    HYLINK,
    FABRIC,
    MLU,
    MEMFABRIC,
    BAREX,
    // Sentinel: must remain the last enumerator.
    kNumTransportTypes,
};

const static int kSupportedTransportTypes = (int)kNumTransportTypes;

inline TransportType c_to_transport_hint(int v) {
    if (v < 0 || v >= kSupportedTransportTypes) return UNSPEC;
    return static_cast<TransportType>(v);
}

inline const char* transportTypeName(TransportType type) {
    switch (type) {
        case UNSPEC:
            return "unspec";
        case RDMA:
            return "rdma";
        case MNNVL:
            return "mnnvl";
        case SHM:
            return "shm";
        case NVLINK:
            return "nvlink";
        case GDS:
            return "gds";
        case IOURING:
            return "io_uring";
        case TCP:
            return "tcp";
        case AscendDirect:
            return "ascend";
        case SUNRISE_LINK:
            return "sunrise_link";
        case TPU:
            return "tpu";
        case UB:
            return "ub";
        case MPCOMM:
            return "mpcomm";
        case HP_TCP:
            return "hp_tcp";
        case MLU:
            return "mlu";
        case XPU:
            return "xpu";
        case HYLINK:
            return "hylink";
        case FABRIC:
            return "fabric";
        case MEMFABRIC:
            return "memfabric";
        case BAREX:
            return "barex";
        case kNumTransportTypes:
            return "unknown";
    }
    return "unknown";
}

inline TransportType parseTransportType(const std::string& str) {
    if (str == "unspec") return UNSPEC;
    if (str == "rdma") return RDMA;
    if (str == "mnnvl") return MNNVL;
    if (str == "shm") return SHM;
    if (str == "nvlink") return NVLINK;
    if (str == "gds") return GDS;
    if (str == "io_uring") return IOURING;
    if (str == "tcp") return TCP;
    if (str == "ascend") return AscendDirect;
    if (str == "sunrise_link") return SUNRISE_LINK;
    if (str == "tpu") return TPU;
    if (str == "ub") return UB;
    if (str == "mpcomm") return MPCOMM;
    if (str == "hp_tcp") return HP_TCP;
    if (str == "xpu") return XPU;
    if (str == "mlu") return MLU;
    if (str == "hylink") return HYLINK;
    if (str == "fabric") return FABRIC;
    if (str == "memfabric") return MEMFABRIC;
    if (str == "barex") return BAREX;
    return UNSPEC;
}

enum class IntentType : int {
    INTENT_UNSPEC = 0,
    FOREGROUND_GET,
    BACKGROUND_PREFETCH,
    MIGRATION,
    CHECKPOINT,
    WEIGHT_LOADING,
    STAGING_INTERNAL,
};

struct Request {
    enum OpCode { READ, WRITE };
    OpCode opcode;
    void* source;
    SegmentID target_id;
    uint64_t target_offset;
    size_t length;
    int priority =
        PRIO_HIGH;  // Request priority (PRIO_HIGH, PRIO_MEDIUM, PRIO_LOW)
    std::optional<std::string>
        policy_name;  // Optional: bind to specific policy by name
    TransportType transport_hint =
        UNSPEC;  // UNSPEC = follow policy; otherwise pin this request to the
                 // name transport.
    // Optional SLO deadline as an absolute steady_clock timestamp in
    // nanoseconds. 0 = no deadline (default), behaves exactly as today.
    // When set, the engine records the feasibility metric (MLU = actual
    // transfer time / available window) on completion, and -- each opt-in --
    // the admission queue orders, promotes and may cancel the request by it
    // (runtime_queue/*) and the RDMA workers order posts by it
    // (transports/rdma/deadline_bw_arbitration). See RFC #2519, RFC #2792
    // and docs/source/design/tent/deadline-scheduling.md.
    uint64_t deadline_ns = 0;
    IntentType intent_type = IntentType::INTENT_UNSPEC;
    // Optional producer-completion event (a cudaEvent_t on CUDA platforms).
    // When set, the copy is ordered after the work captured by the event's
    // most recent record, on the device and without blocking the caller, so
    // the source may be produced on any application stream. The event must
    // stay valid and must not be re-recorded until the request completes.
    // Only transports reporting supportsProducerEvent() honor it; a request
    // whose route cannot honor it (including staged routes) is rejected
    // rather than submitted without the dependency.
    void* producer_event = nullptr;
};

enum TransferStatusEnum {
    INITIAL,
    PENDING,
    INVALID,
    CANCELED,
    COMPLETED,
    TIMEOUT,
    FAILED
};

// Rank for aggregating batch status. Unknown values rank with FAILED so
// getBatchStatus never throws from unordered_map::at during teardown.
inline int transferStatusSeverity(TransferStatusEnum s) {
    switch (s) {
        case INITIAL:
        case PENDING:
        case COMPLETED:
            return 0;
        case INVALID:
            return 1;
        case CANCELED:
            return 2;
        case TIMEOUT:
            return 3;
        case FAILED:
            return 4;
        default:
            return 4;
    }
}

struct TransferStatus {
    TransferStatusEnum s;
    size_t transferred_bytes;
};

// One RDMA NIC's load snapshot. Only NICs currently able to carry traffic
// are reported: a NIC whose context failed to construct or whose port is
// down is omitted rather than listed with a meaningless bandwidth.
struct NicLoadStats {
    std::string device_name;
    uint64_t inflight_bytes{0};
    double ewma_bandwidth_bps{0.0};
};

enum Permission {
    kLocalReadWrite,
    kGlobalReadOnly,
    kGlobalReadWrite,
};

using Location = std::string;
const static std::string kWildcardLocation = "*";

struct MemoryOptions {
    Location location = kWildcardLocation;
    Permission perm = kGlobalReadWrite;
    TransportType type = UNSPEC;
    std::string shm_path = "";
    size_t shm_offset = 0;
    bool internal = false;
    // Nonzero requests a CUDA VMM allocation at this exact global VA.
    // Participants choose a common layout and map each published region at
    // its owner's address. Zero lets the backend choose the local VA.
    uint64_t global_address = 0;
    // The range must stay remotely addressable: allocation/registration
    // fails unless the transport publishes a fabric export instead of
    // silently degrading to a local-only buffer. Only MNNVL can export;
    // a local-only permission contradicts this option. Off by default.
    bool require_remote_export = false;
    // Extent of the VMM mapping that contains this range, as recorded by the
    // allocator that created it (zero = discover it through the driver).
    // A HOST_NUMA mapping made with cuMemCreate/cuMemMap is not recoverable
    // through cuMemGetAddressRange on every driver, and an exporter needs the
    // true base/length to publish the right offset.
    uint64_t allocation_base = 0;
    size_t allocation_length = 0;
};

const std::string kLocalFileSegmentPrefix = "file://";

struct SegmentInfo {
    enum Type { Memory, File };
    struct Buffer {
        uint64_t base, length;
        Location location;
    };
    Type type;
    std::vector<Buffer> buffers;
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_TYPES_H
