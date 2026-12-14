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

#include "device_relay.h"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include <async_simple/coro/SyncAwait.h>
#include <glog/logging.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "device/accelerator_registry.h"
#include "multi_transport_locality.h"
#include "rpc_worker_pool.h"
#include "store_rpc_client_io_context.h"

#if defined(USE_HIP)
#include "transport/hip_transport/hip_transport.h"
#endif

namespace mooncake::store {

namespace device_relay_detail {

struct Range {
    // Where the bytes sit in the requester's slot.
    uint64_t staging_offset;
    // Address in a host segment of the owner.
    uint64_t address;
    uint64_t length;
};

struct Request {
    // Identify the request to fence(), should its outcome be lost.
    std::string requester;
    uint64_t sequence;
    // True moves the requester's bytes into the owner's segment.
    bool write;
    // The requester's transfer engine segment and its slot in there.
    std::string segment;
    uint64_t staging_address;
    std::vector<Range> ranges;
};

struct Response {
    bool ok;
    std::string error;
};

}  // namespace device_relay_detail

namespace {

using device_relay_detail::Range;
using device_relay_detail::Request;
using device_relay_detail::Response;

class RelayOperationState : public OperationState {
   public:
    bool is_completed() override {
        std::lock_guard<std::mutex> lock(mutex_);
        return result_.has_value();
    }

    void set_completed(ErrorCode error_code) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            result_.emplace(error_code);
        }
        cv_.notify_all();
    }

    void wait_for_completion() override {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [this] { return result_.has_value(); });
    }

    TransferStrategy get_strategy() const override {
        return TransferStrategy::DEVICE_RELAY;
    }
};

// A fixed-size piece of the staging memory of one device.
struct Slot {
    size_t device;  // index of the staging buffer
    char* base;
};

// The slots one role has on all devices. They are handed out device by
// device in turn, passing over a device whose slots are all in use, so that
// every device carries its share. A retired slot is never handed out again:
// a peer may still be about to write it.
class SlotPool {
   public:
    // `slots[d]` are the slots on device d.
    void reset(std::vector<std::vector<char*>> slots) {
        std::lock_guard<std::mutex> lock(mutex_);
        free_ = std::move(slots);
        available_ = 0;
        for (const auto& device : free_) available_ += device.size();
        live_ = available_;
        next_ = 0;
        stopped_ = false;
    }

    std::optional<Slot> acquire() {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock,
                 [this] { return stopped_ || live_ == 0 || available_ > 0; });
        if (available_ == 0) return std::nullopt;
        size_t device = next_;
        while (free_[device].empty()) device = (device + 1) % free_.size();
        next_ = (device + 1) % free_.size();
        Slot slot{device, free_[device].back()};
        free_[device].pop_back();
        --available_;
        return slot;
    }

    void release(const Slot& slot) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopped_) return;
            free_[slot.device].push_back(slot.base);
            ++available_;
        }
        cv_.notify_one();
    }

    void retire() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            --live_;
        }
        cv_.notify_all();
    }

    bool empty() {
        std::lock_guard<std::mutex> lock(mutex_);
        return stopped_ || live_ == 0;
    }

    // Waiters, and later callers, get no slot.
    void stop() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopped_ = true;
            free_.clear();
            available_ = 0;
        }
        cv_.notify_all();
    }

   private:
    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<std::vector<char*>> free_;
    // Slots in `free_`, and slots not retired.
    size_t available_ = 0;
    size_t live_ = 0;
    // The device the next slot comes from, if it has one.
    size_t next_ = 0;
    bool stopped_ = true;
};

std::string_view hostOf(std::string_view endpoint) {
    const size_t colon = endpoint.rfind(':');
    return colon == std::string_view::npos ? endpoint
                                           : endpoint.substr(0, colon);
}

// Whether the device transport links this process to a peer's device buffer.
// Without a link the engine would carry the middle hop over the network,
// which the relay is there to avoid.
bool deviceLinked(const TransferMetadata::SegmentDesc& peer,
                  const TransferMetadata::BufferDesc& buffer,
                  const std::string& local_segment_name) {
    if (isLocalIpcReachableTarget(peer.name, local_segment_name)) return true;
#if defined(USE_HIP) && defined(MC_HIP_HAS_FABRIC_HANDLE)
    // Another host is only within reach through a fabric share handle.
    return HipTransport::isFabricReachable(buffer.shm_name);
#else
    (void)buffer;
    return false;
#endif
}

class HostRelayStaging final : public DeviceRelayStaging {
   public:
    HostRelayStaging(int32_t device_id, void* base, size_t size)
        : device_id_(device_id), base_(base), size_(size) {}
    ~HostRelayStaging() override { std::free(base_); }
    int32_t deviceId() const override { return device_id_; }
    void* base() const override { return base_; }
    size_t size() const override { return size_; }
    bool copyIn(void* staging, const void* host, size_t length) override {
        std::memcpy(staging, host, length);
        return true;
    }
    bool copyOut(void* host, const void* staging, size_t length) override {
        std::memcpy(host, staging, length);
        return true;
    }
    bool isHostMemory(const void*) const override { return true; }

   private:
    int32_t device_id_;
    void* base_;
    size_t size_;
};

#if defined(USE_HIP)
class HipRelayStaging final : public DeviceRelayStaging {
   public:
    HipRelayStaging(const device::AcceleratorDevice* device, int32_t device_id,
                    void* base, size_t size)
        : device_(device), device_id_(device_id), base_(base), size_(size) {}
    ~HipRelayStaging() override { HipTransport::freePinnedLocalMemory(base_); }
    int32_t deviceId() const override { return device_id_; }
    void* base() const override { return base_; }
    size_t size() const override { return size_; }
    // The copies run on whichever thread serves the transfer, so each one
    // selects the staging device first.
    bool copyIn(void* staging, const void* host, size_t length) override {
        device_->SetContext(device_id_);
        return device_->Copy(staging, host, length,
                             device::CopyDirection::kHostToDevice);
    }
    bool copyOut(void* host, const void* staging, size_t length) override {
        device_->SetContext(device_id_);
        return device_->Copy(host, staging, length,
                             device::CopyDirection::kDeviceToHost);
    }
    bool isHostMemory(const void* address) const override {
        return device_->QueryPointer(address).kind == device::MemoryKind::kHost;
    }

   private:
    const device::AcceleratorDevice* device_;
    int32_t device_id_;
    void* base_;
    size_t size_;
};
#endif

}  // namespace

std::unique_ptr<DeviceRelayStaging> MakeHostRelayStaging(size_t bytes,
                                                         int32_t device_id) {
    void* base = nullptr;
    if (bytes == 0 || posix_memalign(&base, 4096, bytes) != 0) return nullptr;
    return std::make_unique<HostRelayStaging>(device_id, base, bytes);
}

std::vector<std::unique_ptr<DeviceRelayStaging>> MakeAcceleratorRelayStagings(
    size_t bytes, const std::vector<int32_t>& devices) {
    std::vector<std::unique_ptr<DeviceRelayStaging>> stagings;
#if defined(USE_HIP)
    const auto* device = device::GetAcceleratorRegistry().GetDevice(
        device::AcceleratorVendor::kHip);
    int count = 0;
    if (bytes == 0 || !device || !device->Available(true) ||
        hipGetDeviceCount(&count) != hipSuccess)
        return stagings;
    std::vector<int32_t> ids = devices;
    if (ids.empty()) {
        for (int32_t id = 0; id < count; ++id) ids.push_back(id);
    }
    // allocatePinnedLocalMemory allocates on the current device; put the
    // caller back on its own afterwards.
    const int32_t previous = device->CurrentDeviceId();
    for (const int32_t id : ids) {
        void* base = nullptr;
        if (id < count) {
            device->SetContext(id);
            base = HipTransport::allocatePinnedLocalMemory(bytes);
        }
        if (!base) {
            LOG(WARNING) << "Device relay cannot allocate " << bytes
                         << " bytes on device " << id << " of " << count
                         << ", leaving the device out";
            continue;
        }
        stagings.push_back(
            std::make_unique<HipRelayStaging>(device, id, base, bytes));
    }
    if (previous >= 0) device->SetContext(previous);
#else
    (void)bytes;
    (void)devices;
#endif
    return stagings;
}

class DeviceRelay::Impl {
   public:
    Impl(std::shared_ptr<TransferEngine> engine,
         std::vector<std::unique_ptr<DeviceRelayStaging>> stagings,
         DeviceRelayOptions options, std::string segment_name)
        : engine_(std::move(engine)),
          stagings_(present(std::move(stagings))),
          device_bytes_(stagings_.size()),
          options_(options),
          segment_name_(std::move(segment_name)),
          requester_(UuidToString(generate_uuid())) {}

    ~Impl() { stop(); }

    bool start(const std::string& listen_address,
               const std::string& advertised_host, uint16_t port) {
        if (server_ || !engine_ || stagings_.empty() ||
            engine_->isUsingTent() || options_.slot_bytes == 0 ||
            advertised_host.empty())
            return false;
        // Every device takes both roles: half of its slots each.
        std::vector<std::vector<char*>> outbound_slots, inbound_slots;
        size_t outbound = 0, inbound = 0;
        for (const auto& staging : stagings_) {
            const size_t slots = staging->size() / options_.slot_bytes;
            if (slots < 2) {
                LOG(ERROR) << "Device relay needs two slots of "
                           << options_.slot_bytes << " bytes, device "
                           << staging->deviceId() << " holds "
                           << staging->size();
                return false;
            }
            auto& out = outbound_slots.emplace_back();
            auto& in = inbound_slots.emplace_back();
            for (size_t i = 0; i < slots; ++i) {
                char* slot = static_cast<char*>(staging->base()) +
                             i * options_.slot_bytes;
                (i < slots / 2 ? out : in).push_back(slot);
            }
            outbound += out.size();
            inbound += in.size();
        }
        outbound_.reset(std::move(outbound_slots));
        inbound_.reset(std::move(inbound_slots));

        // Handlers block for a whole request, so they run on worker threads
        // and leave the io threads to the connections. fence() has threads
        // of its own: it has to get through when every transfer is stuck.
        server_ = std::make_unique<coro_rpc::coro_rpc_server>(2, port,
                                                              listen_address);
        transfer_pool_ = std::make_unique<RpcWorkerPool>(
            std::min<size_t>(inbound, kMaxThreads));
        fence_pool_ = std::make_unique<RpcWorkerPool>(2);
        transfer_pool_->Register<&Impl::transfer>(*server_, *this);
        fence_pool_->Register<&Impl::fence>(*server_, *this);
        server_->async_start();
        if (auto error = server_->get_errc()) {
            LOG(ERROR) << "Device relay service failed to start: "
                       << error.message();
            stopServer();
            return false;
        }
        advertised_host_ = advertised_host;
        // An IPv6 literal needs brackets in front of the port.
        const bool bare_ipv6 = advertised_host.find(':') != std::string::npos &&
                               advertised_host.front() != '[';
        endpoint_ =
            (bare_ipv6 ? "[" + advertised_host + "]" : advertised_host) + ":" +
            std::to_string(server_->port());

        const std::string location =
            std::string(kDeviceRelayLocationPrefix) + endpoint_;
        for (size_t i = 0; i < stagings_.size(); ++i) {
            const int rc = engine_->registerLocalMemory(stagings_[i]->base(),
                                                        stagings_[i]->size(),
                                                        location, true, true);
            if (rc == 0) continue;
            LOG(ERROR) << "Device relay failed to register its staging "
                          "memory on device "
                       << stagings_[i]->deviceId() << ", error " << rc;
            while (i-- > 0)
                (void)engine_->unregisterLocalMemory(stagings_[i]->base());
            stopServer();
            return false;
        }
        registered_ = true;

        stopping_ = false;
        for (size_t i = 0; i < std::min<size_t>(outbound, kMaxThreads); ++i)
            workers_.emplace_back([this] { workerLoop(); });
        LOG(INFO) << "Device relay serving at " << endpoint_ << " with "
                  << outbound + inbound << " slots of " << options_.slot_bytes
                  << " bytes on " << stagings_.size() << " device(s)";
        return true;
    }

    void stop() {
        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            stopping_ = true;
        }
        queue_cv_.notify_all();
        for (auto& worker : workers_) worker.join();
        workers_.clear();
        outbound_.stop();
        inbound_.stop();
        stopServer();
        if (registered_) {
            for (const auto& staging : stagings_)
                (void)engine_->unregisterLocalMemory(staging->base());
            registered_ = false;
            const auto s = stats();
            std::string devices;
            for (const auto& device : s.devices) {
                devices += " " + std::to_string(device.device_id) + "=" +
                           std::to_string(device.bytes);
            }
            LOG(INFO) << "Device relay stopped: relayed " << s.relayed_ops
                      << " ops / " << s.relayed_bytes << " bytes, "
                      << s.fallback_ops << " fell back, " << s.failed_ops
                      << " failed; served " << s.served_requests
                      << " requests / " << s.served_bytes << " bytes, rejected "
                      << s.rejected_requests << "; retired " << s.retired_slots
                      << " slots; bytes by device:" << devices;
        }
    }

    const std::string& endpoint() const { return endpoint_; }

    void addRegion(void* base, size_t bytes) {
        std::unique_lock lock(regions_mutex_);
        regions_[reinterpret_cast<uint64_t>(base)] = bytes;
    }

    // Handlers hold the lock shared for a whole request, so this returns
    // once none of them can still touch the region.
    void removeRegion(void* base) {
        std::unique_lock lock(regions_mutex_);
        regions_.erase(reinterpret_cast<uint64_t>(base));
    }

    void setPeerResolver(PeerResolver resolver) {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        resolver_ = std::move(resolver);
        peers_.clear();
    }

    bool eligible(const std::string& endpoint, uint64_t remote, uint64_t length,
                  const std::vector<Slice>& slices) {
        if (!registered_ || endpoint.empty() || endpoint == segment_name_ ||
            length < options_.min_bytes || outbound_.empty())
            return false;
        const auto peer = lookup(endpoint);
        if (!peer || peer->rpc_endpoint == endpoint_) return false;
        if (!options_.same_host &&
            hostOf(peer->rpc_endpoint) == hostOf(endpoint_))
            return false;
        for (const auto& [address, size] : peer->device_ranges) {
            if (remote < address + size && address < remote + length)
                return false;
        }
        for (const auto& slice : slices) {
            if (slice.ptr && !stagings_.front()->isHostMemory(slice.ptr))
                return false;
        }
        return true;
    }

    std::shared_ptr<OperationState> submit(
        std::vector<DeviceRelayTransfer> transfers,
        TransferRequest::OpCode opcode, Fallback fallback) {
        auto state = std::make_shared<RelayOperationState>();
        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            if (stopping_) return nullptr;
            queue_.push_back({std::move(transfers),
                              opcode == TransferRequest::WRITE,
                              std::move(fallback), state});
        }
        queue_cv_.notify_one();
        return state;
    }

    DeviceRelayStats stats() const {
        DeviceRelayStats s;
        s.relayed_ops = relayed_ops_.load();
        s.relayed_bytes = relayed_bytes_.load();
        s.fallback_ops = fallback_ops_.load();
        s.failed_ops = failed_ops_.load();
        s.served_requests = served_requests_.load();
        s.served_bytes = served_bytes_.load();
        s.rejected_requests = rejected_requests_.load();
        s.retired_slots = retired_slots_.load();
        for (size_t i = 0; i < stagings_.size(); ++i) {
            s.devices.push_back(
                {stagings_[i]->deviceId(), device_bytes_[i].load()});
        }
        return s;
    }

    // ---- service: this client owns the host segment -----------------------

    Response transfer(Request request) {
        if (!enter(request.requester, request.sequence)) {
            ++rejected_requests_;
            return {false, "request fenced before it started"};
        }
        Response response = serve(request);
        leave(request.requester, request.sequence);
        if (response.ok) {
            ++served_requests_;
        } else {
            ++rejected_requests_;
            LOG(WARNING) << "Device relay rejected a request from "
                         << request.segment << ": " << response.error;
        }
        return response;
    }

    // Returns once `sequence` of `requester` is not running and never will.
    bool fence(std::string requester, uint64_t sequence) {
        std::unique_lock<std::mutex> lock(requests_mutex_);
        requests_[requester].fenced.insert(sequence);
        requests_cv_.wait(lock, [&] {
            return requests_[requester].running.count(sequence) == 0;
        });
        return true;
    }

   private:
    struct Piece {
        char* slot;        // in this client's slot
        uint64_t host;     // host memory of this client
        uint64_t staging;  // in the peer's slot
        uint64_t length;
    };

    struct Operation {
        std::vector<DeviceRelayTransfer> transfers;
        bool write;
        Fallback fallback;
        std::shared_ptr<RelayOperationState> state;
    };

    struct Requests {
        std::unordered_set<uint64_t> running;
        std::unordered_set<uint64_t> fenced;
    };

    // What a lookup found, kept until `expires`: a peer can start or stop
    // its relay, and mount device memory, at any time.
    struct CachedPeer {
        std::optional<Peer> peer;
        std::chrono::steady_clock::time_point expires;
    };

    enum class Outcome {
        kDone,
        // Nothing of the relay is left running: the engine can redo it.
        kRedo,
        // The peer may still act on the request.
        kUnknown,
    };

    using Clients =
        std::unordered_map<std::string,
                           std::unique_ptr<coro_rpc::coro_rpc_client>>;

    // Threads per role; more slots than this only queue.
    static constexpr size_t kMaxThreads = 16;

    static std::vector<std::unique_ptr<DeviceRelayStaging>> present(
        std::vector<std::unique_ptr<DeviceRelayStaging>> stagings) {
        std::erase(stagings, nullptr);
        return stagings;
    }

    bool enter(const std::string& requester, uint64_t sequence) {
        std::lock_guard<std::mutex> lock(requests_mutex_);
        auto& requests = requests_[requester];
        if (requests.fenced.count(sequence)) return false;
        requests.running.insert(sequence);
        return true;
    }

    void leave(const std::string& requester, uint64_t sequence) {
        {
            std::lock_guard<std::mutex> lock(requests_mutex_);
            auto it = requests_.find(requester);
            it->second.running.erase(sequence);
            if (it->second.running.empty() && it->second.fenced.empty())
                requests_.erase(it);
        }
        requests_cv_.notify_all();
    }

    // The handlers still running finish before this returns.
    void stopServer() {
        server_.reset();
        transfer_pool_.reset();
        fence_pool_.reset();
    }

    bool inRegion(uint64_t address, uint64_t length) const {
        auto it = regions_.upper_bound(address);
        if (it == regions_.begin()) return false;
        --it;
        return length <= it->second &&
               address - it->first <= it->second - length;
    }

    // Moves the pieces between this client's slot and the peer's, and
    // returns once the engine has finished with all of them.
    bool runEngine(SegmentHandle segment, const std::vector<Piece>& pieces,
                   TransferRequest::OpCode opcode) {
        std::vector<TransferRequest> requests;
        requests.reserve(pieces.size());
        for (const auto& piece : pieces) {
            TransferRequest request;
            request.opcode = opcode;
            request.source = piece.slot;
            request.target_id = segment;
            request.target_offset = piece.staging;
            request.length = piece.length;
            requests.push_back(request);
        }
        const BatchID batch = engine_->allocateBatchID(requests.size());
        if (batch == INVALID_BATCH_ID) return false;
        if (!engine_->submitTransfer(batch, requests).ok()) {
            (void)engine_->freeBatchID(batch);
            return false;
        }
        bool ok = true;
        for (size_t i = 0; i < requests.size(); ++i) {
            for (size_t spins = 0;; ++spins) {
                TransferStatus status;
                if (!engine_->getTransferStatus(batch, i, status).ok()) {
                    ok = false;
                    break;
                }
                if (status.s == TransferStatusEnum::COMPLETED) break;
                if (status.s == TransferStatusEnum::FAILED ||
                    status.s == TransferStatusEnum::CANCELED ||
                    status.s == TransferStatusEnum::INVALID ||
                    status.s == TransferStatusEnum::TIMEOUT) {
                    ok = false;
                    break;
                }
                if (spins < 200)
                    std::this_thread::yield();
                else
                    std::this_thread::sleep_for(std::chrono::microseconds(50));
            }
        }
        (void)engine_->freeBatchID(batch);
        return ok;
    }

    Response serve(const Request& request) {
        // Shared for the whole request: removeRegion waits for it.
        std::shared_lock regions(regions_mutex_);
        for (const auto& range : request.ranges) {
            if (range.length == 0 || !inRegion(range.address, range.length))
                return {false, "range outside the mounted host segments"};
            if (range.staging_offset > UINT64_MAX - request.staging_address)
                return {false, "bad staging offset"};
        }
        // The middle hop runs from here, so this side needs the device link
        // to the requester as well.
        if (!lookup(request.segment))
            return {false, "no device link to " + request.segment};
        const SegmentHandle segment = engine_->openSegment(request.segment);
        if (segment == static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT))
            return {false, "cannot open segment " + request.segment};
        const auto slot = inbound_.acquire();
        if (!slot) return {false, "no staging slot"};
        char* const base = slot->base;
        DeviceRelayStaging& staging = *stagings_[slot->device];

        Response response{true, {}};
        uint64_t bytes = 0;
        size_t index = 0;
        uint64_t done = 0;
        std::vector<Piece> pieces;
        while (response.ok && index < request.ranges.size()) {
            // Requests larger than a slot go through it in several rounds.
            pieces.clear();
            uint64_t used = 0;
            while (index < request.ranges.size() &&
                   used < options_.slot_bytes) {
                const auto& range = request.ranges[index];
                const uint64_t take = std::min<uint64_t>(
                    range.length - done, options_.slot_bytes - used);
                pieces.push_back(
                    {base + used, range.address + done,
                     request.staging_address + range.staging_offset + done,
                     take});
                used += take;
                done += take;
                if (done == range.length) {
                    ++index;
                    done = 0;
                }
            }
            if (request.write) {
                if (!runEngine(segment, pieces, TransferRequest::READ)) {
                    response = {false, "transfer from the requester failed"};
                    break;
                }
                for (const auto& piece : pieces) {
                    if (!staging.copyOut(reinterpret_cast<void*>(piece.host),
                                         piece.slot, piece.length)) {
                        response = {false, "copy to host memory failed"};
                        break;
                    }
                }
            } else {
                for (const auto& piece : pieces) {
                    if (!staging.copyIn(piece.slot,
                                        reinterpret_cast<void*>(piece.host),
                                        piece.length)) {
                        response = {false, "copy from host memory failed"};
                        break;
                    }
                }
                if (response.ok &&
                    !runEngine(segment, pieces, TransferRequest::WRITE))
                    response = {false, "transfer to the requester failed"};
            }
            bytes += used;
        }
        inbound_.release(*slot);
        if (response.ok) {
            served_bytes_ += bytes;
            device_bytes_[slot->device] += bytes;
        }
        return response;
    }

    // ---- requester: this client starts the transfer -----------------------

    std::optional<Peer> resolveFromSegment(const std::string& endpoint) {
        const SegmentHandle segment = engine_->openSegment(endpoint);
        if (segment == static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT))
            return std::nullopt;
        const auto desc = engine_->getMetadata()->getSegmentDescByID(segment);
        if (!desc) return std::nullopt;
        Peer peer;
        for (const auto& buffer : desc->buffers) {
            // Host buffers carry no share handle.
            if (buffer.shm_name.empty()) continue;
            peer.device_ranges.emplace_back(buffer.addr, buffer.length);
            if (!std::string_view(buffer.name)
                     .starts_with(kDeviceRelayLocationPrefix))
                continue;
            if (!deviceLinked(*desc, buffer, segment_name_))
                return std::nullopt;
            peer.rpc_endpoint =
                buffer.name.substr(kDeviceRelayLocationPrefix.size());
        }
        if (peer.rpc_endpoint.empty()) return std::nullopt;
        return peer;
    }

    std::optional<Peer> lookup(const std::string& endpoint) {
        PeerResolver resolver;
        {
            std::lock_guard<std::mutex> lock(peers_mutex_);
            auto it = peers_.find(endpoint);
            if (it != peers_.end() &&
                std::chrono::steady_clock::now() < it->second.expires)
                return it->second.peer;
            resolver = resolver_;
        }
        // Not under the lock: opening a segment can go to the network.
        auto peer =
            resolver ? resolver(endpoint) : resolveFromSegment(endpoint);
        std::lock_guard<std::mutex> lock(peers_mutex_);
        peers_[endpoint] = {
            peer, std::chrono::steady_clock::now() + options_.peer_retry};
        return peer;
    }

    // Leaves the peer alone for a while; the engine carries its transfers.
    void suspend(const std::string& endpoint) {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        peers_[endpoint] = {std::nullopt, std::chrono::steady_clock::now() +
                                              options_.peer_retry};
    }

    Outcome call(const std::string& rpc_endpoint, const Request& request,
                 Clients& clients) {
        auto& client = clients[rpc_endpoint];
        if (!client) {
            client = std::make_unique<coro_rpc::coro_rpc_client>(
                GetStoreRpcClientIoContextPool().get_executor());
            auto error =
                async_simple::coro::syncAwait(client->connect(rpc_endpoint));
            if (error.val()) {
                LOG(WARNING) << "Device relay cannot reach " << rpc_endpoint
                             << ": " << error.message();
                clients.erase(rpc_endpoint);
                return Outcome::kRedo;
            }
        }
        auto result = async_simple::coro::syncAwait(
            client->call_for<&Impl::transfer>(options_.rpc_timeout, request));
        if (!result) {
            LOG(WARNING) << "Device relay request to " << rpc_endpoint
                         << " failed: " << result.error().msg;
            clients.erase(rpc_endpoint);
            return Outcome::kUnknown;
        }
        if (!result->ok) {
            LOG(WARNING) << "Device relay request refused by " << rpc_endpoint
                         << ": " << result->error;
            return Outcome::kRedo;
        }
        return Outcome::kDone;
    }

    // After a lost reply: true once the peer confirms the request is not
    // running and will not start.
    bool fencePeer(const std::string& rpc_endpoint, uint64_t sequence) {
        const auto timeout =
            std::max(options_.rpc_timeout, std::chrono::milliseconds(1000));
        for (int attempt = 0; attempt < 3; ++attempt) {
            coro_rpc::coro_rpc_client client(
                GetStoreRpcClientIoContextPool().get_executor());
            auto error =
                async_simple::coro::syncAwait(client.connect(rpc_endpoint));
            if (error.val()) continue;
            auto fenced = async_simple::coro::syncAwait(
                client.call_for<&Impl::fence>(timeout, requester_, sequence));
            if (fenced && *fenced) return true;
        }
        return false;
    }

    // One round with the peer: stages what the pieces describe in `slot`,
    // has the peer move it, and for a read copies it out again.
    Outcome exchange(const Slot& slot, const std::string& endpoint,
                     const Peer& peer, const Request& request,
                     const std::vector<Piece>& pieces, Clients& clients) {
        DeviceRelayStaging& staging = *stagings_[slot.device];
        if (request.write) {
            for (const auto& piece : pieces) {
                if (!staging.copyIn(piece.slot,
                                    reinterpret_cast<void*>(piece.host),
                                    piece.length))
                    return Outcome::kRedo;
            }
        }
        Outcome outcome = call(peer.rpc_endpoint, request, clients);
        if (outcome == Outcome::kUnknown &&
            fencePeer(peer.rpc_endpoint, request.sequence))
            outcome = Outcome::kRedo;
        if (outcome != Outcome::kDone) {
            suspend(endpoint);
            return outcome;
        }
        if (!request.write) {
            for (const auto& piece : pieces) {
                if (!staging.copyOut(reinterpret_cast<void*>(piece.host),
                                     piece.slot, piece.length))
                    return Outcome::kRedo;
            }
        }
        return Outcome::kDone;
    }

    Outcome relay(const Operation& op, Clients& clients, uint64_t& bytes) {
        size_t index = 0;
        uint64_t done = 0;
        std::vector<Piece> pieces;
        while (index < op.transfers.size()) {
            const std::string& endpoint = op.transfers[index].endpoint;
            const auto peer = lookup(endpoint);
            if (!peer) return Outcome::kRedo;
            // A slot for every round rather than for the transfer, so that
            // one large transfer goes over all devices too.
            const auto slot = outbound_.acquire();
            if (!slot) return Outcome::kRedo;

            // One round: what fits the slot, for one peer.
            Request request{requester_,
                            ++sequence_,
                            op.write,
                            segment_name_,
                            reinterpret_cast<uint64_t>(slot->base),
                            {}};
            pieces.clear();
            uint64_t used = 0;
            while (index < op.transfers.size() && used < options_.slot_bytes &&
                   op.transfers[index].endpoint == endpoint) {
                const auto& transfer = op.transfers[index];
                const uint64_t take = std::min<uint64_t>(
                    transfer.length - done, options_.slot_bytes - used);
                if (take > 0) {
                    request.ranges.push_back(
                        {used, transfer.remote + done, take});
                    pieces.push_back(
                        {slot->base + used,
                         reinterpret_cast<uint64_t>(transfer.local) + done, 0,
                         take});
                }
                used += take;
                done += take;
                if (done == transfer.length) {
                    ++index;
                    done = 0;
                }
            }
            const Outcome outcome = request.ranges.empty()
                                        ? Outcome::kDone
                                        : exchange(*slot, endpoint, *peer,
                                                   request, pieces, clients);
            if (outcome == Outcome::kUnknown) {
                // The peer could not be fenced and may still read or write
                // the slot, so it stays out of use.
                outbound_.retire();
                ++retired_slots_;
                LOG(ERROR) << "Device relay retired a staging slot on device "
                           << stagings_[slot->device]->deviceId()
                           << ": the outcome of a request is unknown";
            } else {
                outbound_.release(*slot);
            }
            if (outcome != Outcome::kDone) return outcome;
            bytes += used;
            device_bytes_[slot->device] += used;
        }
        return Outcome::kDone;
    }

    void workerLoop() {
        Clients clients;
        while (true) {
            Operation op;
            {
                std::unique_lock<std::mutex> lock(queue_mutex_);
                queue_cv_.wait(lock,
                               [this] { return stopping_ || !queue_.empty(); });
                if (queue_.empty()) return;
                op = std::move(queue_.front());
                queue_.pop_front();
            }
            uint64_t bytes = 0;
            ErrorCode result = ErrorCode::TRANSFER_FAIL;
            switch (relay(op, clients, bytes)) {
                case Outcome::kDone:
                    ++relayed_ops_;
                    relayed_bytes_ += bytes;
                    result = ErrorCode::OK;
                    break;
                case Outcome::kRedo:
                    if (op.fallback) {
                        ++fallback_ops_;
                        result = op.fallback();
                    } else {
                        ++failed_ops_;
                    }
                    break;
                case Outcome::kUnknown:
                    // Redoing it could race with the peer finishing late.
                    ++failed_ops_;
                    break;
            }
            op.state->set_completed(result);
        }
    }

    std::shared_ptr<TransferEngine> engine_;
    // One buffer for each device, and the bytes staged in it.
    std::vector<std::unique_ptr<DeviceRelayStaging>> stagings_;
    std::vector<std::atomic<uint64_t>> device_bytes_;
    const DeviceRelayOptions options_;
    const std::string segment_name_;
    const std::string requester_;
    std::atomic<uint64_t> sequence_{0};
    std::string advertised_host_;
    std::string endpoint_;
    std::atomic<bool> registered_{false};

    SlotPool outbound_;
    SlotPool inbound_;

    mutable std::shared_mutex regions_mutex_;
    std::map<uint64_t, uint64_t> regions_;

    std::mutex requests_mutex_;
    std::condition_variable requests_cv_;
    std::unordered_map<std::string, Requests> requests_;

    std::mutex peers_mutex_;
    std::unordered_map<std::string, CachedPeer> peers_;
    PeerResolver resolver_;

    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    std::deque<Operation> queue_;
    bool stopping_ = true;
    std::vector<std::thread> workers_;

    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    std::unique_ptr<RpcWorkerPool> transfer_pool_;
    std::unique_ptr<RpcWorkerPool> fence_pool_;

    std::atomic<uint64_t> relayed_ops_{0};
    std::atomic<uint64_t> relayed_bytes_{0};
    std::atomic<uint64_t> fallback_ops_{0};
    std::atomic<uint64_t> failed_ops_{0};
    std::atomic<uint64_t> served_requests_{0};
    std::atomic<uint64_t> served_bytes_{0};
    std::atomic<uint64_t> rejected_requests_{0};
    std::atomic<uint64_t> retired_slots_{0};
};

DeviceRelay::DeviceRelay(
    std::shared_ptr<TransferEngine> engine,
    std::vector<std::unique_ptr<DeviceRelayStaging>> stagings,
    DeviceRelayOptions options, std::string segment_name)
    : impl_(std::make_unique<Impl>(std::move(engine), std::move(stagings),
                                   options, std::move(segment_name))) {}

DeviceRelay::~DeviceRelay() = default;

bool DeviceRelay::start(const std::string& listen_address,
                        const std::string& advertised_host, uint16_t port) {
    return impl_->start(listen_address, advertised_host, port);
}

const std::string& DeviceRelay::endpoint() const { return impl_->endpoint(); }

void DeviceRelay::stop() { impl_->stop(); }

void DeviceRelay::addRegion(void* base, size_t bytes) {
    impl_->addRegion(base, bytes);
}

void DeviceRelay::removeRegion(void* base) { impl_->removeRegion(base); }

void DeviceRelay::setPeerResolver(PeerResolver resolver) {
    impl_->setPeerResolver(std::move(resolver));
}

bool DeviceRelay::eligible(const std::string& endpoint, uint64_t remote,
                           uint64_t length, const std::vector<Slice>& slices) {
    return impl_->eligible(endpoint, remote, length, slices);
}

std::shared_ptr<OperationState> DeviceRelay::submit(
    std::vector<DeviceRelayTransfer> transfers, TransferRequest::OpCode opcode,
    Fallback fallback) {
    return impl_->submit(std::move(transfers), opcode, std::move(fallback));
}

DeviceRelayStats DeviceRelay::stats() const { return impl_->stats(); }

}  // namespace mooncake::store
