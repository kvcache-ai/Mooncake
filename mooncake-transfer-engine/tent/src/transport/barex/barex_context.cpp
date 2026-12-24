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

#include "barex_context.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>

#include "tent/transport/barex/barex_config.h"

#ifdef USE_CUDA
#include "tent/platform/cuda_utils.h"
#endif

namespace mooncake::tent {
namespace bx = accl::barex;

namespace {
template <class T>
bool stop(std::unique_ptr<T>& resource) {
    if (!resource) return true;
    if (resource->Shutdown() != bx::BAREX_SUCCESS ||
        resource->WaitStop() != bx::BAREX_SUCCESS)
        return false;
    resource.reset();
    return true;
}

// Reject VMM-backed allocations and propagate unexpected probe errors.
Status checkAllocation(void* addr, bx::device_type type) {
#ifdef USE_CUDA
    if (type == bx::GPU) {
        if (!ensureCudaDriverInit())
            return Status::CudaError("BareX cannot initialize the CUDA driver");
        CUmemGenericAllocationHandle handle{};
        auto result =
            MOONCAKE_CUDA_SYMBOL(cuMemRetainAllocationHandle)(&handle, addr);
        if (result == CUDA_SUCCESS) {
            if (MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle) != CUDA_SUCCESS)
                return Status::CudaError("BareX could not release VMM handle");
            return Status::InvalidArgument(
                "BareX requires non-VMM device memory (use cudaMalloc)");
        }
        if (result != CUDA_ERROR_INVALID_VALUE)
            return Status::CudaError("BareX VMM probe failed: " +
                                     std::to_string(result));
    }
#endif
    return Status::OK();
}

struct Callback : bx::XChannelCallback {
    void OnRecvCall(bx::XChannel*, char*, size_t, bx::x_msg_header) override {}
};

bool parseLocation(std::string_view location, bx::device_type& type, int& id) {
    type = bx::CPU;
    id = 0;
    if (location == kWildcardLocation || location == "cpu") return true;
    if (location.starts_with("cpu:")) {
        location.remove_prefix(4);
#ifdef USE_CUDA
    } else if (location.starts_with("cuda:")) {
        type = bx::GPU;
        location.remove_prefix(5);
#endif
    } else {
        return false;
    }
    int index = 0;
    auto end = location.data() + location.size();
    auto result = std::from_chars(location.data(), end, index);
    if (result.ec != std::errc{} || result.ptr != end || index < 0)
        return false;
    if (type == bx::GPU) id = index;
    return true;
}
}  // namespace

Status BarexContext::start(const Config& config,
                           std::shared_ptr<ControlService> metadata) {
    barex::EndpointPlan plan;
    CHECK_STATUS(plan.parse(config));
    bx::XDeviceManager* manager = nullptr;
    if (bx::XDeviceManager::Singleton(manager) != bx::BAREX_SUCCESS)
        return Status::InternalError("BareX device discovery failed");
    const auto& devices = manager->AllDevices();
    for (const auto& entry : plan.endpoints) {
        auto it = std::find_if(devices.begin(), devices.end(), [&](auto* dev) {
            return dev->GetName() == entry.nic;
        });
        if (it == devices.end())
            return Status::InvalidArgument("Unknown BareX NIC: " + entry.nic);
        // Own the endpoint before starting it so a partial start is drained.
        auto& endpoint = endpoints_.emplace_back(std::make_unique<Endpoint>());
        CHECK_STATUS(endpoint->start(*it, plan.ip, entry.port));
    }
    for (const auto& [gpu, index] : plan.gpu_to_endpoint)
        endpoints_[index]->lanes.push_back(gpu);
    gpu_to_endpoint_ = std::move(plan.gpu_to_endpoint);
    // A device buffer may need a host stage and have no BareX key itself.
    // Advertise support separately from the keys on registered buffers.
    auto& segments = metadata->segmentManager();
    CHECK_STATUS(segments.updateLocal([](SegmentDesc& segment) {
        auto& memory = std::get<MemorySegmentDesc>(segment.detail);
        memory.transport_attrs[BAREX] = "1";
        return Status::OK();
    }));
    CHECK_STATUS(segments.synchronizeLocal());
    metadata_ = std::move(metadata);
    accepting_ = true;
    return Status::OK();
}

Status BarexContext::Endpoint::start(bx::XDevice* device, const std::string& ip,
                                     uint16_t port) {
    local.ip = ip;
    local.port = port;
    local.nic = device->GetId();
    const auto name = "tent-barex-" + std::to_string(port);
    bx::XSimpleMempool* raw_pool = nullptr;
    if (bx::XSimpleMempool::NewInstance(raw_pool, name, {device}) !=
        bx::BAREX_SUCCESS)
        return Status::InternalError("BareX memory pool failed");
    pool.reset(raw_pool);
    bx::XThreadpool* raw_threads = nullptr;
    if (bx::XThreadpool::NewInstance(raw_threads, 2, name) != bx::BAREX_SUCCESS)
        return Status::InternalError("BareX thread pool failed");
    threads.reset(raw_threads);
    for (auto* ctx : {&server, &client}) {
        bx::XContext* raw = nullptr;
        // NewInstance takes ownership of the callback even on failure.
        if (bx::XContext::NewInstance(
                raw, bx::XConfigUtil::DefaultContextConfig(),
                std::make_unique<Callback>().release(), device, raw_pool,
                raw_threads) != bx::BAREX_SUCCESS)
            return Status::InternalError("BareX context creation failed");
        ctx->reset(raw);
        if (raw->Start() != bx::BAREX_SUCCESS)
            return Status::InternalError("BareX context start failed");
    }
    bx::XListener* raw_listener = nullptr;
    if (bx::XListener::NewInstance(raw_listener, 1, local.port, bx::TIMER_3S,
                                   {server.get()}) != bx::BAREX_SUCCESS)
        return Status::InternalError("BareX listener creation failed");
    // Failed listeners are directly destructible. Shutdown is only legal
    // after Listen succeeds, otherwise it prevents the later SDK drains.
    std::unique_ptr<bx::XListener> pending(raw_listener);
    if (pending->Listen() != bx::BAREX_SUCCESS)
        return Status::InternalError("BareX listen failed");
    listener = std::move(pending);
    bx::XConnector* raw_connector = nullptr;
    if (bx::XConnector::NewInstance(raw_connector, 1, bx::TIMER_3S,
                                    {client.get()}) != bx::BAREX_SUCCESS)
        return Status::InternalError("BareX connector creation failed");
    connector.reset(raw_connector);
    return Status::OK();
}

BarexContext::Submission::Submission(BarexContext& context)
    : context_(context) {
    std::lock_guard lock(context_.mutex_);
    active_ = context_.accepting_;
    if (active_) ++context_.submissions_;
}

BarexContext::Submission::~Submission() {
    if (!active_) return;
    std::unique_lock lock(context_.mutex_);
    // An earlier request may still hold the old channel between resolve and
    // post. The SDK forbids using a channel after Destroy, even via shared_ptr.
    if (context_.submissions_ == 1 && !context_.retired_.empty()) {
        auto retired = std::exchange(context_.retired_, {});
        lock.unlock();
        for (const auto& [endpoint, channel] : retired)
            context_.endpoints_[endpoint]->close(channel);
        lock.lock();
    }
    if (--context_.submissions_ == 0 && !context_.accepting_)
        context_.idle_.notify_one();
}

Status BarexContext::quiesce() {
    std::call_once(shutdown_, &BarexContext::drain, this);
    return drain_status_;
}

void BarexContext::drain() {
    {
        std::unique_lock lock(mutex_);
        accepting_ = false;
        idle_.wait(lock, [this] { return submissions_ == 0; });
    }

    for (const auto& endpoint : endpoints_) endpoint->progress->close();
    for (const auto& endpoint : endpoints_) {
        if (!endpoint->drain()) {
            drain_status_ =
                Status::InternalError("BareX failed to drain SDK resources");
            LOG(ERROR) << drain_status_.ToString();
        }
    }
}

bool BarexContext::Endpoint::drain() {
    // Pending connects are drained by the connector. Their callbacks own the
    // connection slot and never refer back to this context.
    for (const auto& [_, slot] : channels) {
        if (slot->ready.wait_for(std::chrono::seconds(0)) ==
            std::future_status::ready) {
            if (auto channel = slot->ready.get()) close(channel);
        }
    }
    channels.clear();
    if (stop(connector) && stop(listener) && stop(client) && stop(server) &&
        stop(threads))
        return true;

    // Keep dependencies of an undrained SDK context alive. Other endpoints
    // must still be drained and their registrations released.
    connector.release();
    listener.release();
    client.release();
    server.release();
    threads.release();
    pool.release();
    return false;
}

BarexContext::~BarexContext() {
    (void)quiesce();
    for (const auto& [_, buffer] : buffers_) {
        const auto& reg = buffer.registration;
        if (reg && !release(*reg))
            LOG(ERROR) << "BareX deregistration failed during teardown";
    }
    for (auto& endpoint : endpoints_) {
        if (!stop(endpoint->pool)) {
            endpoint->pool.release();
            LOG(ERROR) << "BareX failed to stop the memory pool";
        }
    }
}

void BarexContext::Endpoint::close(const Channel& channel) {
    if (channel->IsActive()) {
        auto result = connector->CloseChannel(
            channel, [channel](bx::Status) { channel->Destroy(); });
        if (result == bx::BAREX_SUCCESS || result == bx::BAREX_ERR_CHANNEL_STAT)
            return;
    }
    // This initiates local close even when registry removal is disabled.
    // Never retry a channel which the SDK may already have destroyed.
    const auto rc = connector->CloseAndDeleteChannel(channel);
    if (rc != bx::BAREX_SUCCESS && rc != bx::BAREX_ERR_DOUBLE_FREE) {
        LOG_EVERY_N(WARNING, 100) << "BareX local channel cleanup: " << rc;
    }
}

Status BarexContext::connect(const Registration& local, const barex::Peer& peer,
                             int lane, Channel& out) {
    auto& endpoint = *endpoints_[local.endpoint];
    const Endpoint::Key key{peer.ip, peer.port, lane};
    // Share an in-progress connect for this endpoint. An inactive cached
    // channel may be replaced once. Never retry a newly failed connection.
    for (int attempt = 0; attempt < 2; ++attempt) {
        std::shared_ptr<Connection> slot;
        bool initiate = false;
        {
            std::lock_guard lock(mutex_);
            auto& cached = endpoint.channels[key];
            if (!cached) {
                cached = std::make_shared<Connection>();
                initiate = true;
            }
            slot = cached;
        }
        if (initiate) {
            auto done = [slot](Channel ch, bx::Status status) {
                slot->promise.set_value(status.IsOk() ? ch : nullptr);
            };
            if (endpoint.connector->Connect(peer.ip, peer.port, done) !=
                bx::BAREX_SUCCESS)
                slot->promise.set_value(nullptr);
        }
        // The SDK uses TIMER_3S. A late callback can still fill this slot.
        if (slot->ready.wait_for(std::chrono::seconds(5)) !=
            std::future_status::ready)
            return Status::TimedOut("BareX connection timed out");
        auto channel = slot->ready.get();
        const bool active = channel && channel->IsActive();
        if (active && channel->GetPeerNicId() == peer.nic) {
            out = std::move(channel);
            return Status::OK();
        }
        {
            std::lock_guard lock(mutex_);
            auto it = endpoint.channels.find(key);
            if (it != endpoint.channels.end() && it->second == slot) {
                endpoint.channels.erase(it);
                if (channel) retired_.emplace_back(local.endpoint, channel);
            }
        }
        if (active) return Status::NeedsRefreshCache("BareX peer NIC changed");
        if (!channel || initiate) break;
    }
    return Status::RpcServiceError("BareX connection failed");
}

Status BarexContext::add(BufferDesc& desc, Permission permission) {
    auto reg = std::make_shared<Registration>();
    if (!desc.addr ||
        !barex::contains(desc.addr, desc.length, desc.addr, desc.length) ||
        permission != kGlobalReadWrite ||
        !parseLocation(desc.location, reg->type, reg->device))
        return Status::InvalidArgument("Invalid BareX registration");

    reg->base = desc.addr;
    reg->length = desc.length;
#ifdef USE_CUDA
    if (desc.location == kWildcardLocation) {
        CudaPointerInfo info;
        if (getCudaPointerInfo(reinterpret_cast<void*>(desc.addr), info) ==
                CUDA_SUCCESS &&
            info.isCuda()) {
            reg->type = bx::GPU;
            reg->device = info.device;
        }
    }
#endif
    reg->endpoint = 0;
    if (reg->type == bx::GPU && !gpu_to_endpoint_.empty()) {
        auto it = gpu_to_endpoint_.find(reg->device);
        if (it == gpu_to_endpoint_.end())
            return Status::InvalidArgument("BareX GPU has no configured NIC");
        reg->endpoint = it->second;
    }
    auto& endpoint = *endpoints_[reg->endpoint];

    // Reserve the range while the SDK registers it. Overlapping regions would
    // make predecessor lookup ambiguous when resolving a local DMA address.
    {
        std::lock_guard lock(mutex_);
        auto next = buffers_.lower_bound(desc.addr);
        if (next != buffers_.end() && next->first - desc.addr < desc.length)
            return Status::InvalidArgument("Overlapping BareX registration");
        if (next != buffers_.begin()) {
            auto prev = std::prev(next);
            if (desc.addr - prev->first < prev->second.length)
                return Status::InvalidArgument(
                    "Overlapping BareX registration");
        }
        buffers_.emplace_hint(next, desc.addr, Buffer{desc.length, nullptr});
    }

    reg->progress = endpoint.progress;
    std::vector<uint32_t> rkeys;
    const auto chunks = barex::chunkCount(desc.length);
    reg->lkeys.reserve(chunks);
    reg->regions.reserve(chunks);
    rkeys.reserve(chunks);
    auto rollback = [&](Status status) {
        const bool complete = release(*reg);
        finishRemoval(std::move(reg), complete);
        if (!complete)
            return Status::RdmaError(
                "BareX registration rollback failed, range quarantined: " +
                status.ToString());
        return status;
    };
    for (uint64_t offset = 0; offset < desc.length;) {
        const auto size =
            std::min<uint64_t>(barex::kChunkBytes, desc.length - offset);
        auto* addr = reinterpret_cast<void*>(desc.addr + offset);
        auto status = checkAllocation(addr, reg->type);
        if (!status.ok()) return rollback(status);
        bx::memp_t mem{};
        const auto rc =
            endpoint.pool->RegUserMr(mem, addr, size, reg->type, reg->device);
        if (rc != bx::BAREX_SUCCESS)
            return rollback(Status::RdmaError(
                "BareX MR registration failed at offset " +
                std::to_string(offset) + ", code " + std::to_string(rc)));
        // Even a successful registration with unusable keys needs rollback.
        reg->lkeys.push_back(UINT32_MAX);
        const auto it = mem.mrs.find(endpoint.local.nic);
        if (it == mem.mrs.end() || !it->second || !it->second->lkey ||
            !it->second->rkey)
            return rollback(Status::RdmaError("BareX MR has missing keys"));
        reg->lkeys.back() = it->second->lkey;
        rkeys.push_back(it->second->rkey);
        reg->regions.push_back(std::move(mem));
        offset += size;
    }
    desc.transport_attrs[BAREX] = barex::encodeKeys(endpoint.local, rkeys);
    desc.transports.push_back(BAREX);
    {
        std::lock_guard lock(mutex_);
        buffers_.at(desc.addr).registration = std::move(reg);
    }
    return Status::OK();
}

bool BarexContext::release(Registration& reg) {
    auto& pool = endpoints_[reg.endpoint]->pool;
    if (!pool) return false;
    return barex::releaseChunks(reg.lkeys, [&](uint64_t offset) {
        auto* addr = reinterpret_cast<void*>(reg.base + offset);
        const auto rc = pool->DeregUserMr(addr, reg.type);
        if (rc == bx::BAREX_SUCCESS) return true;
        // The SDK can erase its address entry before reporting a hardware
        // error. An unknown address is not proof that DMA has stopped.
        LOG(ERROR) << "BareX deregistration failed at offset " << offset
                   << ", code " << rc;
        return false;
    });
}

void BarexContext::finishRemoval(std::shared_ptr<Registration> reg,
                                 bool complete) {
    std::lock_guard lock(mutex_);
    if (complete) {
        buffers_.erase(reg->base);
    } else {
        auto& entry = buffers_.at(reg->base);
        entry.quarantined = true;
        entry.registration = std::move(reg);
    }
}

bool BarexContext::tracks(const BufferDesc& desc) const {
    std::lock_guard lock(mutex_);
    auto it = buffers_.find(desc.addr);
    return it != buffers_.end() && it->second.length == desc.length;
}

bool BarexContext::quarantined(const BufferDesc& desc) const {
    std::lock_guard lock(mutex_);
    auto it = buffers_.lower_bound(desc.addr);
    if (it != buffers_.begin() && desc.length) {
        auto prev = std::prev(it);
        if (desc.addr - prev->first < prev->second.length) it = prev;
    }
    for (; it != buffers_.end(); ++it) {
        if (it->first > desc.addr && it->first - desc.addr >= desc.length)
            break;
        if (!it->second.registration || it->second.quarantined) return true;
    }
    return false;
}

Status BarexContext::remove(BufferDesc& desc, bool quarantine_only) {
    std::shared_ptr<Registration> reg;
    {
        std::lock_guard lock(mutex_);
        auto it = buffers_.find(desc.addr);
        if (it == buffers_.end())
            return quarantine_only
                       ? Status::OK()
                       : Status::InvalidArgument("Unknown BareX registration");
        auto& entry = it->second;
        if (!entry.registration)
            return Status::TooManyRequests("BareX registration is changing");
        if (quarantine_only && !entry.quarantined) return Status::OK();
        if (desc.length != entry.length && !(quarantine_only && !desc.length))
            return Status::InvalidArgument(
                "BareX deregistration size mismatch");
        if (entry.registration.use_count() > 1)
            return Status::TooManyRequests("BareX DMA still pending");
        reg = std::move(entry.registration);
    }
    const bool complete = release(*reg);
    finishRemoval(std::move(reg), complete);
    desc.transport_attrs.erase(BAREX);
    std::erase(desc.transports, BAREX);
    if (!complete)
        return Status::RdmaError(
            "BareX deregistration failed, range quarantined");
    return Status::OK();
}

Status BarexContext::resolve(std::span<const Request> requests,
                             Payload& payload, Route& route,
                             const Route* previous) {
    const auto& req = requests.front();
    if (!req.source || !req.length ||
        req.target_offset > UINT64_MAX - req.length || req.producer_event ||
        (req.opcode != Request::READ && req.opcode != Request::WRITE))
        return Status::InvalidArgument("Invalid BareX request");

    const auto addr = reinterpret_cast<uint64_t>(req.source);
    auto& local = route.local;
    // The preceding operation still pins its immutable registration. Reuse
    // it only within this submission, never across unregister/register.
    if (previous &&
        barex::contains(previous->local->base, previous->local->length, addr,
                        req.length)) {
        local = previous->local;
    } else {
        std::lock_guard lock(mutex_);
        auto it = buffers_.upper_bound(addr);
        if (it == buffers_.begin())
            return Status::InvalidArgument("Missing BareX local registration");
        --it;
        if (!it->second.registration || it->second.quarantined ||
            !barex::contains(it->first, it->second.length, addr, req.length))
            return Status::InvalidArgument("Invalid BareX local range");
        local = it->second.registration;
    }

    // The cache pins an immutable snapshot without holding a lock. Connect
    // inside the callback so a changed NIC triggers the cache's bounded retry.
    return metadata_->segmentManager().withCachedSegment(
        req.target_id, [&](SegmentDesc* segment) -> Status {
            auto* buf = segment && segment->type == SegmentType::Memory
                            ? segment->findBuffer(req.target_offset, req.length)
                            : nullptr;
            if (!buf)
                return Status::NeedsRefreshCache(
                    "Missing BareX remote registration");
            const auto attr = buf->transport_attrs.find(BAREX);
            if (attr == buf->transport_attrs.end())
                return Status::NeedsRefreshCache("Missing BareX remote keys");
            barex::RemoteKeys remote;
            route.count = barex::batchPrefix(
                requests, local->base, local->length, buf->addr, buf->length);
            if (!route.count || !remote.decode(attr->second, buf->length))
                return Status::InvalidArgument(
                    "Invalid BareX remote registration");

            payload.clear();
            payload.reserve(route.count);
            for (const auto& entry : requests.first(route.count)) {
                const auto src = reinterpret_cast<uint64_t>(entry.source);
                auto emit = [&](uint64_t pos, uint32_t length, uint32_t lkey,
                                uint32_t rkey) {
                    auto& item = payload.emplace_back();
                    item.sg.addr = src + pos;
                    item.sg.length = length;
                    item.sg.lkey = lkey;
                    item.data.d_type = local->type;
                    item.data.device_id = local->device;
                    item.r_addr = entry.target_offset + pos;
                    item.r_key = rkey;
                    item.r_ttl_ms = UINT64_MAX;
                };
                if (!barex::planSpans(local->lkeys, remote, src - local->base,
                                      entry.target_offset - buf->addr,
                                      entry.length, emit))
                    return Status::InvalidArgument("Invalid BareX chunk key");
            }
            route.peer = std::move(remote.peer);
            if (previous && local == previous->local &&
                route.peer.sameEndpoint(previous->peer) &&
                previous->channel->IsActive()) {
                route.channel = previous->channel;
                return Status::OK();
            }
            const auto& lanes = endpoints_[local->endpoint]->lanes;
            const bool mapped = local->type == bx::GPU && !lanes.empty();
            // Both GPUs use the same channel order. Keep a single metadata
            // snapshot and never split a request across completions.
            if (mapped && lanes.size() == 2 && !previous &&
                route.count == requests.size() &&
                payload.size() == route.count &&
                barex::useChannelPair(requests)) {
                CHECK_STATUS(
                    connect(*local, route.peer, lanes[0], route.channel));
                return connect(*local, route.peer, lanes[1], route.secondary);
            }
            return connect(*local, route.peer, mapped ? local->device : -1,
                           route.channel);
        });
}

}  // namespace mooncake::tent
