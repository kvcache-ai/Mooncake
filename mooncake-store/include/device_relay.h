// Copyright(C) 2026 Advanced Micro Devices, Inc. All rights reserved.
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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "transfer_engine.h"
#include "transfer_task.h"
#include "types.h"

namespace mooncake::store {

// Moves host memory between two Store clients through device memory:
//
//   host buffer -> local staging -> peer staging -> peer host segment
//
// The middle hop is an ordinary transfer between two registered device
// buffers, so it takes whatever link the device transport has between the two
// accelerators (a UALink fabric between trays, for instance). The transfer
// engine cannot do the two outer hops by itself: only the process owning a
// host buffer can copy it to or from its accelerator. Each client therefore
// runs a small RPC service; the client starting a transfer stages its side
// and asks the segment owner to do the rest.

// Location under which a client registers its staging memory. Device
// transports publish the location as the buffer name, which is how peers
// learn the address of the relay service: "device-relay:<host>:<port>".
inline constexpr std::string_view kDeviceRelayLocationPrefix = "device-relay:";

// Staging memory on one device and the copies between it and host memory.
class DeviceRelayStaging {
   public:
    virtual ~DeviceRelayStaging() = default;
    // The device the memory is on, as the process numbers its devices.
    virtual int32_t deviceId() const = 0;
    virtual void* base() const = 0;
    virtual size_t size() const = 0;
    virtual bool copyIn(void* staging, const void* host, size_t length) = 0;
    virtual bool copyOut(void* host, const void* staging, size_t length) = 0;
    virtual bool isHostMemory(const void* address) const = 0;
};

// `bytes` of device memory on each of `devices`, or on every device the
// process sees when the list is empty. A device that cannot provide the
// memory is left out; the result is empty when none can, or when this build
// supports no accelerator.
std::vector<std::unique_ptr<DeviceRelayStaging>> MakeAcceleratorRelayStagings(
    size_t bytes, const std::vector<int32_t>& devices = {});

// Host memory standing in for device memory, to run the relay without an
// accelerator.
std::unique_ptr<DeviceRelayStaging> MakeHostRelayStaging(size_t bytes,
                                                         int32_t device_id = 0);

struct DeviceRelayOptions {
    // Largest piece moved in one round. The staging memory of a device is
    // cut into slots of this size: half stage this client's transfers, half
    // serve peers.
    size_t slot_bytes = 16ull << 20;
    // Also relay to other processes on this host.
    bool same_host = false;
    // Smaller transfers stay on the transfer engine.
    size_t min_bytes = 0;
    std::chrono::milliseconds rpc_timeout{60000};
    // How long a peer that failed, or has no relay, is left alone, and how
    // long what is known about a peer is trusted.
    std::chrono::milliseconds peer_retry{30000};
};

// `length` bytes between `local` and address `remote` of the segment
// `endpoint` owns.
struct DeviceRelayTransfer {
    std::string endpoint;
    void* local = nullptr;
    uint64_t remote = 0;
    uint64_t length = 0;
};

struct DeviceRelayStats {
    uint64_t relayed_ops = 0;
    uint64_t relayed_bytes = 0;
    // Finished by the transfer engine after the relay gave up.
    uint64_t fallback_ops = 0;
    uint64_t failed_ops = 0;
    uint64_t served_requests = 0;
    uint64_t served_bytes = 0;
    uint64_t rejected_requests = 0;
    uint64_t retired_slots = 0;
    // Bytes staged on each device, for either role.
    struct Device {
        int32_t device_id = 0;
        uint64_t bytes = 0;
    };
    std::vector<Device> devices;
};

class DeviceRelay {
   public:
    // `segment_name` is the name peers open this client's transfer engine
    // segment with. Rounds take the staging buffers in turn, so every device
    // carries its share of the traffic.
    DeviceRelay(std::shared_ptr<TransferEngine> engine,
                std::vector<std::unique_ptr<DeviceRelayStaging>> stagings,
                DeviceRelayOptions options, std::string segment_name);
    ~DeviceRelay();
    DeviceRelay(const DeviceRelay&) = delete;
    DeviceRelay& operator=(const DeviceRelay&) = delete;

    // Registers the staging memory and starts serving peers, which reach the
    // service at `advertised_host`. Port zero selects a free port.
    bool start(const std::string& listen_address,
               const std::string& advertised_host, uint16_t port = 0);
    // "<advertised_host>:<port>" once started.
    const std::string& endpoint() const;
    // Finishes the transfers already submitted and stops serving. Later
    // transfers are not taken; the destructor does the same.
    void stop();

    // Host memory peers may read and write through the relay. removeRegion
    // returns once no request is using the region.
    void addRegion(void* base, size_t bytes);
    void removeRegion(void* base);

    struct Peer {
        std::string rpc_endpoint;
        // Device buffers of the peer: targets inside them are not relayed.
        std::vector<std::pair<uint64_t, uint64_t>> device_ranges;
    };
    // Replaces the lookup in the transfer engine's segment descriptors.
    using PeerResolver =
        std::function<std::optional<Peer>(const std::string& endpoint)>;
    void setPeerResolver(PeerResolver resolver);

    // Whether a transfer between `slices` and [remote, remote + length) of
    // `endpoint` can be relayed.
    bool eligible(const std::string& endpoint, uint64_t remote, uint64_t length,
                  const std::vector<Slice>& slices);

    // Runs the transfers in order. `fallback` redoes all of them on the
    // transfer engine when the relay gives up, which it only does once the
    // peer has stopped touching the memory involved.
    using Fallback = std::function<ErrorCode()>;
    std::shared_ptr<OperationState> submit(
        std::vector<DeviceRelayTransfer> transfers,
        TransferRequest::OpCode opcode, Fallback fallback);

    DeviceRelayStats stats() const;

   private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake::store
