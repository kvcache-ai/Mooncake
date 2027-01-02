#include "control_plane/link_manager.h"

#include <cstring>
#include <type_traits>

#if !defined(USE_MUSA) && !defined(USE_XPU)
#include <cuda.h>
#include <cuda_runtime.h>
#endif

#include "pg_gpu_api.h"
#include <transfer_engine.h>

#include "memory_location.h"
#include "pg_utils.h"

namespace mooncake {

static_assert(sizeof(std::atomic<int32_t>) == sizeof(int32_t) &&
                  std::atomic<int32_t>::is_always_lock_free,
              "warmup_recv_region_ requires lock-free 32-bit atomics");

#if !defined(USE_MUSA) && !defined(USE_XPU)
static bool checkSupportFabricMem() {
    const char* nvlink_ipc = getenv("MC_USE_NVLINK_IPC");
    bool fabric_enabled = nvlink_ipc && strcmp(nvlink_ipc, "0") == 0;
    if (!fabric_enabled) return false;

    int num_devices = 0;
    cudaError_t err = cudaGetDeviceCount(&num_devices);
    if (err != cudaSuccess || num_devices == 0) return false;

    for (int dev = 0; dev < num_devices; ++dev) {
        int supported = 0;
        MOONCAKE_CUDA_SYMBOL(cuDeviceGetAttribute)(
            &supported, CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_FABRIC_SUPPORTED, dev);
        if (!supported) return false;
    }
    return true;
}
#else
static bool checkSupportFabricMem() { return false; }
#endif

bool LinkManager::supportFabricMem() {
    static bool cached = checkSupportFabricMem();
    return cached;
}

PGResult<void> LinkManager::init(GlobalRank rank, int max_world_size,
                                 TransferEngine* engine) {
    PG_VALIDATE_STATE(!shutdown_requested_.load(std::memory_order_acquire),
                      "LinkManager cannot be initialized after shutdown");
    if (initialized_.load(std::memory_order_acquire)) return {};
    PG_VALIDATE_ARG(max_world_size > 0 && max_world_size <= kMaxNumRanks,
                    "LinkManager world size is outside the supported range");

    rank_ = rank;
    max_world_size_ = max_world_size;
    engine_ = engine;
    local_server_name_ = engine_->getLocalIpAndPort();
    skip_warmup_ = supportFabricMem();
    peers_.resize(max_world_size_);
    read_state_ = std::vector<PeerReadState>(max_world_size_);

    if (!skip_warmup_) {
        auto warmup_send_region = std::make_unique<int32_t>(1);
        auto warmup_recv_region =
            std::make_unique<std::atomic<int32_t>[]>(max_world_size_);
        for (int peer = 0; peer < max_world_size_; ++peer) {
            warmup_recv_region[peer].store(0, std::memory_order_relaxed);
        }

        PG_TRY_TE(engine_->registerLocalMemory(
            warmup_send_region.get(), sizeof(int32_t), kWildcardLocation));

        const int rc = engine_->registerLocalMemory(
            warmup_recv_region.get(), max_world_size_ * sizeof(int32_t),
            kWildcardLocation);
        if (rc != 0) engine_->unregisterLocalMemory(warmup_send_region.get());
        PG_TRY_TE(rc);

        warmup_send_region_ = std::move(warmup_send_region);
        warmup_recv_region_ = std::move(warmup_recv_region);
    }

    initialized_.store(true, std::memory_order_release);
    return {};
}

void LinkManager::start(uint64_t self_rank_epoch) {
    if (!initialized_.load(std::memory_order_acquire)) {
        LOG(ERROR) << "LinkManager: start() called before init()";
        return;
    }
    if (shutdown_requested_.load(std::memory_order_acquire)) return;
    if (started_.exchange(true, std::memory_order_acq_rel)) return;

    const auto self_target_id = engine_->openSegment(local_server_name_);
    std::optional<TransferMetadata::SegmentID> old_self_target_id;
    bool aborted = false;
    {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        if (shutdown_requested_.load(std::memory_order_acquire) ||
            !started_.load(std::memory_order_acquire)) {
            aborted = true;
        } else {
            auto& link = peers_[rank_];
            old_self_target_id = std::move(link.target_id);
            link.target_id = std::nullopt;
            ++link.generation;
            link.state = PeerLinkState::Connected;
            link.is_candidate = false;
            link.target_rank_epoch = self_rank_epoch;
            link.server_name = local_server_name_;
            link.target_id = self_target_id;
        }
    }

    if (old_self_target_id.has_value() &&
        *old_self_target_id != static_cast<SegmentHandle>(-1)) {
        engine_->closeSegment(*old_self_target_id);
    }

    if (aborted) {
        if (self_target_id != static_cast<SegmentHandle>(-1)) {
            engine_->closeSegment(self_target_id);
        }
        return;
    }

    publishLinkUp(rank_, self_target_id, self_rank_epoch);

    {
        std::lock_guard<std::mutex> lock(wakeup_mutex_);
        wakeup_pending_ = false;
    }
    poller_running_.store(true, std::memory_order_release);
    poller_thread_ = std::thread([this] { pollerLoop(); });
}

void LinkManager::stop() {
    if (!initialized_.load(std::memory_order_acquire)) return;

    started_.store(false, std::memory_order_release);
    poller_running_.store(false, std::memory_order_release);
    wakeup();
    if (poller_thread_.joinable()) {
        poller_thread_.join();
    }

    std::vector<DetachedPeerResources> to_cleanup(max_world_size_);
    {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        for (int peer = 0; peer < max_world_size_; ++peer) {
            auto& link = peers_[peer];
            ++link.generation;
            if (link.target_id.has_value()) {
                to_cleanup[peer].target_id = std::move(link.target_id);
                link.target_id = std::nullopt;
            } else if (link.deferred_close_target_id.has_value()) {
                to_cleanup[peer].target_id =
                    std::move(link.deferred_close_target_id);
                link.deferred_close_target_id = std::nullopt;
            }
            if (link.probe_batch_id.has_value()) {
                to_cleanup[peer].probe_batch_id =
                    std::move(link.probe_batch_id);
                link.probe_batch_id = std::nullopt;
            }
            // Segment metadata belongs to the TransferEngine.
            // removeLocalSegment is only valid while refreshing a live peer,
            // not during shutdown.
            link.health_check_requested = false;
            link.health_check_in_progress = false;
            link.state = PeerLinkState::Idle;
            link.is_candidate = false;
        }
    }
    io_idle_cv_.notify_all();

    for (int peer = 0; peer < max_world_size_; ++peer) {
        publishLinkDown(peer);
        cleanupDetachedResources(to_cleanup[peer]);
    }
    if (warmup_recv_region_) {
        for (int peer = 0; peer < max_world_size_; ++peer) {
            warmup_recv_region_[peer].store(0, std::memory_order_relaxed);
        }
    }
}

void LinkManager::shutdown() {
    if (shutdown_requested_.exchange(true, std::memory_order_acq_rel)) return;

    stop();

    // Release warmup regions.
    if (warmup_send_region_) {
        engine_->unregisterLocalMemory(warmup_send_region_.get());
        warmup_send_region_.reset();
    }
    if (warmup_recv_region_) {
        engine_->unregisterLocalMemory(warmup_recv_region_.get());
        warmup_recv_region_.reset();
    }
}

std::string LinkManager::localServerName() const { return local_server_name_; }

uint64_t LinkManager::getWarmupRecvAddr() const {
    if (skip_warmup_ || !warmup_recv_region_) return 0;
    return reinterpret_cast<uint64_t>(warmup_recv_region_.get());
}

void LinkManager::enablePeerProbe(GlobalRank peer, uint64_t target_rank_epoch,
                                  const std::string& server_name,
                                  uint64_t warmup_recv_addr) {
    if (peer == rank_) return;
    if (!rankInRange(peer)) return;

    DetachedPeerResources detached;
    bool torn_down = false;
    {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        auto& link = peers_[peer];

        // Peer lifecycle pushes can arrive out of order.  Never let metadata
        // for an older rank incarnation replace the current probe target.
        if (target_rank_epoch < link.target_rank_epoch) return;
        if (target_rank_epoch > link.target_rank_epoch) {
            tearDownPeerLinkLocked(peer, detached);
            link.target_rank_epoch = target_rank_epoch;
            link.server_name.clear();
            link.warmup_recv_addr = 0;
            link.probe_backoff = PeerLink::kProbeBackoffMin;
            torn_down = true;
        }
        if (link.server_name != server_name ||
            link.warmup_recv_addr != warmup_recv_addr) {
            ++link.generation;
        }
        link.server_name = server_name;
        link.warmup_recv_addr = warmup_recv_addr;
        link.is_candidate = true;
        link.skip_warmup = skip_warmup_;

        // Reset probe backoff so connection attempt starts promptly.
        link.probe_backoff = PeerLink::kProbeBackoffMin;
        link.next_probe_time = std::chrono::steady_clock::now();
    }

    if (torn_down) {
        publishLinkDown(peer);
    }
    cleanupDetachedResources(detached);
    wakeup();
}

void LinkManager::disconnect(GlobalRank peer) {
    if (peer == rank_) return;
    if (!rankInRange(peer)) return;

    DetachedPeerResources detached;
    {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        tearDownPeerLinkLocked(peer, detached);
    }

    publishLinkDown(peer);
    cleanupDetachedResources(detached);
}

void LinkManager::requestHealthCheck(GlobalRank peer) {
    if (peer == rank_) return;
    if (!rankInRange(peer)) return;

    bool should_wakeup = false;
    {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        auto& link = peers_[peer];
        if (!link.is_candidate || link.state != PeerLinkState::Connected ||
            !link.target_id.has_value() || link.skip_warmup ||
            !warmup_send_region_ || link.warmup_recv_addr == 0) {
            return;
        }
        if (link.health_check_requested) return;

        link.health_check_requested = true;
        link.probe_backoff = PeerLink::kProbeBackoffMin;
        link.next_probe_time = std::chrono::steady_clock::now();
        should_wakeup = true;
    }
    if (should_wakeup) {
        wakeup();
    }
}

void LinkManager::stopReconnect(GlobalRank peer) {
    if (peer == rank_) return;
    if (!rankInRange(peer)) return;

    std::optional<BatchID> batch_to_free;
    {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        auto& link = peers_[peer];
        link.is_candidate = false;
        link.health_check_requested = false;
        ++link.generation;
        if (link.probe_batch_id.has_value() && !link.health_check_in_progress) {
            batch_to_free = std::move(link.probe_batch_id);
            link.probe_batch_id = std::nullopt;
        }
    }

    if (batch_to_free.has_value()) {
        engine_->freeBatchID(*batch_to_free);
    }
}

bool LinkManager::isConnected(GlobalRank peer) const {
    if (!rankInRange(peer)) return false;
    return read_state_[peer].link_connected.load(std::memory_order_acquire) !=
           0;
}

void LinkManager::setEventCallback(EventCallback callback) {
    std::lock_guard<std::mutex> lock(event_callback_mutex_);
    event_callback_ = std::move(callback);
}

std::optional<TransferMetadata::SegmentID> LinkManager::resolvePeer(
    GlobalRank peer) const {
    if (!rankInRange(peer)) return std::nullopt;

    auto& rs = read_state_[peer];
    constexpr int kMaxReadAttempts = 64;

    for (int attempt = 0; attempt < kMaxReadAttempts; ++attempt) {
        const uint64_t v1 = rs.version.load(std::memory_order_acquire);
        if ((v1 & 1U) != 0) {
            if (attempt < 16) {
                MOONCAKE_PG_PAUSE();
            } else {
                std::this_thread::yield();
            }
            continue;
        }

        if (rs.link_connected.load(std::memory_order_relaxed) == 0) {
            std::atomic_thread_fence(std::memory_order_acquire);
            const uint64_t v2 = rs.version.load(std::memory_order_relaxed);
            if (v1 == v2) return std::nullopt;
            continue;
        }

        const auto target_id = rs.target_id.load(std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_acquire);
        const uint64_t v2 = rs.version.load(std::memory_order_relaxed);
        if (v1 == v2) {
            return target_id;
        }
    }

    return std::nullopt;
}

void LinkManager::refreshPeerSegment(GlobalRank peer) {
    if (peer == rank_) return;
    if (!rankInRange(peer)) return;

    uint64_t snap_generation = 0;
    TransferMetadata::SegmentID old_target_id = 0;
    std::string server_name;
    {
        std::unique_lock<std::mutex> lock(peers_mutex_);
        io_idle_cv_.wait(lock, [&] {
            const auto& link = peers_[peer];
            return link.state != PeerLinkState::Connected ||
                   (!link.health_check_in_progress &&
                    !link.refresh_in_progress);
        });
        auto& link = peers_[peer];

        // Only meaningful for connected peers.
        if (link.state != PeerLinkState::Connected) return;
        if (!link.target_id.has_value()) return;

        link.refresh_in_progress = true;
        snap_generation = link.generation;
        old_target_id = *link.target_id;
        server_name = link.server_name;
    }

    engine_->closeSegment(old_target_id);
    engine_->removeLocalSegment(server_name);
    const auto new_target_id = engine_->openSegment(server_name);

    bool committed = false;
    {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        auto& link = peers_[peer];
        link.refresh_in_progress = false;
        if (link.generation == snap_generation &&
            link.state == PeerLinkState::Connected &&
            link.target_id.has_value()) {
            link.target_id = new_target_id;
            committed = true;
        }
    }
    io_idle_cv_.notify_all();

    if (committed) {
        auto& rs = read_state_[peer];
        const uint64_t odd_v = beginReadStateWrite(rs);
        rs.target_id.store(new_target_id, std::memory_order_relaxed);
        endReadStateWrite(rs, odd_v);
    } else if (new_target_id != static_cast<SegmentHandle>(-1)) {
        engine_->closeSegment(new_target_id);
    }
}

void LinkManager::publishLinkUp(GlobalRank peer,
                                TransferMetadata::SegmentID target_id,
                                uint64_t target_rank_epoch) {
    if (!rankInRange(peer)) return;
    auto& rs = read_state_[peer];
    const uint64_t odd_v = beginReadStateWrite(rs);
    rs.target_id.store(target_id, std::memory_order_relaxed);
    rs.link_connected.store(1, std::memory_order_relaxed);
    endReadStateWrite(rs, odd_v);
    emit(TELinkUpEvent{
        .peer = peer,
        .target_rank_epoch = target_rank_epoch,
    });
}

void LinkManager::publishLinkDown(GlobalRank peer) {
    if (!rankInRange(peer)) return;
    auto& rs = read_state_[peer];
    const uint64_t odd_v = beginReadStateWrite(rs);
    rs.link_connected.store(0, std::memory_order_relaxed);
    endReadStateWrite(rs, odd_v);
}

uint64_t LinkManager::beginReadStateWrite(PeerReadState& rs) {
    uint64_t v = rs.version.load(std::memory_order_relaxed);
    while ((v & 1U) != 0 || !rs.version.compare_exchange_weak(
                                v, v + 1, std::memory_order_acquire,
                                std::memory_order_relaxed)) {
        if ((v & 1U) != 0) {
            MOONCAKE_PG_PAUSE();
            v = rs.version.load(std::memory_order_relaxed);
        }
    }
    std::atomic_thread_fence(std::memory_order_release);
    return v + 1;
}

void LinkManager::endReadStateWrite(PeerReadState& rs, uint64_t odd_version) {
    rs.version.store(odd_version + 1, std::memory_order_release);
}

void LinkManager::tearDownPeerLinkLocked(GlobalRank peer,
                                         DetachedPeerResources& detached) {
    auto& link = peers_[peer];
    ++link.generation;

    if (link.refresh_in_progress) {
        // refreshPeerSegment owns and closes old target_id.
        link.target_id = std::nullopt;
    } else if (link.target_id.has_value()) {
        if (link.health_check_in_progress) {
            link.deferred_close_target_id = link.target_id;
        } else {
            detached.target_id = link.target_id;
        }
        link.target_id = std::nullopt;
    }

    if (!link.refresh_in_progress && !link.server_name.empty()) {
        detached.server_name_to_remove = link.server_name;
    }

    if (link.probe_batch_id.has_value()) {
        if (!link.health_check_in_progress) {
            detached.probe_batch_id = link.probe_batch_id;
        }
        link.probe_batch_id = std::nullopt;
    }

    link.health_check_requested = false;
    link.state = PeerLinkState::Idle;
}

void LinkManager::cleanupDetachedResources(DetachedPeerResources& resources) {
    if (resources.target_id.has_value()) {
        engine_->closeSegment(*resources.target_id);
        resources.target_id = std::nullopt;
    }
    if (!resources.server_name_to_remove.empty()) {
        engine_->removeLocalSegment(resources.server_name_to_remove);
        resources.server_name_to_remove.clear();
    }
    if (resources.probe_batch_id.has_value()) {
        engine_->freeBatchID(*resources.probe_batch_id);
        resources.probe_batch_id = std::nullopt;
    }
}

void LinkManager::emit(TELinkUpEvent event) {
    EventCallback callback;
    {
        std::lock_guard<std::mutex> lock(event_callback_mutex_);
        callback = event_callback_;
    }
    if (callback) {
        callback(std::move(event));
    }
}

void LinkManager::wakeup() {
    {
        std::lock_guard<std::mutex> lock(wakeup_mutex_);
        wakeup_pending_ = true;
    }
    wakeup_cv_.notify_one();
}

void LinkManager::pollerLoop() {
    while (poller_running_.load(std::memory_order_acquire)) {
        bool did_work = false;

        // Find the next eligible peer to probe under a single lock.
        GlobalRank connection_peer = kInvalidGlobalRank;
        GlobalRank health_check_peer = kInvalidGlobalRank;
        {
            std::lock_guard<std::mutex> lock(peers_mutex_);
            auto now = std::chrono::steady_clock::now();

            for (int peer = 0; peer < max_world_size_; ++peer) {
                if (peer == rank_) continue;

                auto& link = peers_[peer];
                if (!link.is_candidate) continue;
                if (link.state == PeerLinkState::Connected) {
                    if (link.health_check_requested &&
                        !link.health_check_in_progress &&
                        !link.refresh_in_progress &&
                        now >= link.next_probe_time) {
                        health_check_peer = peer;
                        break;
                    }
                    continue;
                }
                if (now < link.next_probe_time) continue;

                // Schedule next probe attempt with exponential backoff.
                link.next_probe_time = now + link.probe_backoff;
                connection_peer = peer;
                break;  // probe one per iteration
            }
        }

        if (health_check_peer != kInvalidGlobalRank) {
            did_work = advanceHealthCheck(health_check_peer);
        } else if (connection_peer != kInvalidGlobalRank) {
            did_work = advanceConnection(connection_peer);
        }

        // Sleep a bit if idle, or a tiny bit if active (to avoid busy-loop).
        {
            std::unique_lock<std::mutex> lock(wakeup_mutex_);
            if (!wakeup_pending_ &&
                poller_running_.load(std::memory_order_acquire)) {
                auto sleep_ms =
                    did_work ? kPollerActiveSleepMs : kPollerIdleSleepMs;
                wakeup_cv_.wait_for(
                    lock, std::chrono::milliseconds(sleep_ms), [this] {
                        return wakeup_pending_ ||
                               !poller_running_.load(std::memory_order_acquire);
                    });
            }
            wakeup_pending_ = false;
        }
    }
}

bool LinkManager::advanceHealthCheck(GlobalRank peer) {
    uint64_t snap_generation = 0;
    uint64_t snap_epoch = 0;
    TransferMetadata::SegmentID snap_target_id = 0;
    uint64_t snap_warmup_addr = 0;
    std::optional<BatchID> existing_batch_id;

    {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        auto& link = peers_[peer];
        if (!link.is_candidate || link.state != PeerLinkState::Connected ||
            !link.health_check_requested || !link.target_id.has_value() ||
            link.health_check_in_progress || link.refresh_in_progress) {
            return false;
        }

        link.health_check_in_progress = true;
        snap_generation = link.generation;
        snap_epoch = link.target_rank_epoch;
        snap_target_id = *link.target_id;
        snap_warmup_addr = link.warmup_recv_addr;
        existing_batch_id = link.probe_batch_id;
    }

    if (!existing_batch_id.has_value()) {
        const auto batch_id = engine_->allocateBatchID(1);
        const uint64_t target_offset =
            snap_warmup_addr + rank_ * sizeof(int32_t);
        engine_->submitTransfer(batch_id,
                                {TransferRequest{
                                    .opcode = TransferRequest::WRITE,
                                    .source = warmup_send_region_.get(),
                                    .target_id = snap_target_id,
                                    .target_offset = target_offset,
                                    .length = sizeof(int32_t),
                                }});

        bool committed = false;
        std::optional<TransferMetadata::SegmentID> deferred_close;
        {
            std::lock_guard<std::mutex> lock(peers_mutex_);
            auto& link = peers_[peer];
            link.health_check_in_progress = false;
            deferred_close = std::move(link.deferred_close_target_id);
            link.deferred_close_target_id = std::nullopt;
            if (link.generation == snap_generation && link.is_candidate &&
                link.state == PeerLinkState::Connected &&
                link.health_check_requested) {
                link.probe_batch_id = batch_id;
                link.next_probe_time =
                    std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(kPollerActiveSleepMs);
                committed = true;
            }
        }
        io_idle_cv_.notify_all();

        if (!committed) {
            engine_->freeBatchID(batch_id);
        }
        if (deferred_close.has_value()) {
            engine_->closeSegment(*deferred_close);
        }
        return committed;
    }

    const BatchID batch_id = *existing_batch_id;
    TransferStatus status;
    engine_->getTransferStatus(batch_id, 0, status);

    bool emit_link_up = false;
    bool log_failed = false;
    bool did_work = false;
    std::optional<BatchID> batch_to_free;
    std::optional<TransferMetadata::SegmentID> deferred_close;
    {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        auto& link = peers_[peer];
        link.health_check_in_progress = false;
        deferred_close = std::move(link.deferred_close_target_id);
        link.deferred_close_target_id = std::nullopt;

        const bool still_owner = (link.generation == snap_generation &&
                                  link.probe_batch_id == batch_id);
        if (!still_owner) {
            batch_to_free = batch_id;
        } else if (status.s == TransferStatusEnum::COMPLETED) {
            link.probe_batch_id = std::nullopt;
            link.health_check_requested = false;
            link.probe_backoff = PeerLink::kProbeBackoffMin;
            batch_to_free = batch_id;
            emit_link_up = true;
            did_work = true;
        } else if (status.s == TransferStatusEnum::FAILED) {
            link.probe_batch_id = std::nullopt;
            const auto now = std::chrono::steady_clock::now();
            link.next_probe_time = now + link.probe_backoff;
            link.probe_backoff =
                std::min(link.probe_backoff * 2, PeerLink::kProbeBackoffMax);
            batch_to_free = batch_id;
            log_failed = true;
        } else {
            if (link.health_check_requested) {
                link.next_probe_time =
                    std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(kPollerActiveSleepMs);
            }
            did_work = true;
        }
    }
    io_idle_cv_.notify_all();

    if (log_failed) {
        LOG(WARNING) << "LinkManager: health check rank " << rank_ << " -> "
                     << peer << " FAILED";
    }
    if (batch_to_free.has_value()) {
        engine_->freeBatchID(*batch_to_free);
    }
    if (deferred_close.has_value()) {
        engine_->closeSegment(*deferred_close);
    }
    if (emit_link_up) {
        emit(TELinkUpEvent{.peer = peer, .target_rank_epoch = snap_epoch});
    }
    return did_work;
}

bool LinkManager::advanceConnection(GlobalRank peer) {
    enum class Stage {
        None,
        OpenSegment,
        PollWarmupTransfer,
        CheckPeerWarmup,
    };

    Stage stage = Stage::None;
    uint64_t snap_generation = 0;
    uint64_t snap_epoch = 0;
    uint64_t snap_warmup_addr = 0;
    bool snap_skip_warmup = false;
    std::string snap_server_name;
    std::optional<TransferMetadata::SegmentID> snap_target_id;
    std::optional<BatchID> snap_batch_id;

    {
        std::lock_guard<std::mutex> lock(peers_mutex_);
        auto& link = peers_[peer];
        if (!link.is_candidate || link.state == PeerLinkState::Connected) {
            return false;
        }
        snap_generation = link.generation;
        snap_epoch = link.target_rank_epoch;
        snap_warmup_addr = link.warmup_recv_addr;
        snap_skip_warmup = link.skip_warmup;

        switch (link.state) {
            case PeerLinkState::Idle:
                if (link.server_name.empty()) return false;
                snap_server_name = link.server_name;
                stage = Stage::OpenSegment;
                break;

            case PeerLinkState::WaitingWarmupTransfer:
                if (!link.probe_batch_id.has_value()) {
                    link.state = PeerLinkState::Idle;
                    return false;
                }
                snap_batch_id = link.probe_batch_id;
                snap_target_id = link.target_id;
                stage = Stage::PollWarmupTransfer;
                break;

            case PeerLinkState::WaitingPeerWarmup:
                if (!warmup_recv_region_) {
                    link.state = PeerLinkState::Idle;
                    return false;
                }
                snap_target_id = link.target_id;
                stage = Stage::CheckPeerWarmup;
                break;

            case PeerLinkState::Connected:
                return false;
        }
    }

    if (stage == Stage::OpenSegment) {
        const auto segment_id = engine_->openSegment(snap_server_name);
        if (segment_id == static_cast<SegmentHandle>(-1)) {
            LOG(WARNING) << "[LINK] openSegment failed rank=" << rank_
                         << " peer=" << peer
                         << " server_name=" << snap_server_name;
            std::lock_guard<std::mutex> lock(peers_mutex_);
            auto& link = peers_[peer];
            if (link.generation == snap_generation && link.is_candidate &&
                link.state == PeerLinkState::Idle) {
                link.probe_backoff = std::min(link.probe_backoff * 2,
                                              PeerLink::kProbeBackoffMax);
            }
            return false;
        }

        std::optional<BatchID> batch_id;
        if (!snap_skip_warmup && peer <= rank_) {
            // Warmup handshake based on total ordering to avoid both sides
            // initiating warmup simultaneously.
            batch_id = engine_->allocateBatchID(1);
            const uint64_t target_offset =
                snap_warmup_addr + rank_ * sizeof(int32_t);

            engine_->submitTransfer(*batch_id,
                                    {TransferRequest{
                                        .opcode = TransferRequest::WRITE,
                                        .source = warmup_send_region_.get(),
                                        .target_id = segment_id,
                                        .target_offset = target_offset,
                                        .length = sizeof(int32_t),
                                    }});
        }

        bool publish_up = false;
        bool stale = false;
        {
            std::lock_guard<std::mutex> lock(peers_mutex_);
            auto& link = peers_[peer];
            if (link.generation != snap_generation || !link.is_candidate ||
                link.state != PeerLinkState::Idle) {
                stale = true;
            } else {
                link.target_id = segment_id;
                if (snap_skip_warmup) {
                    link.state = PeerLinkState::Connected;
                    link.probe_backoff = PeerLink::kProbeBackoffMin;
                    publish_up = true;
                } else if (batch_id.has_value()) {
                    link.probe_batch_id = *batch_id;
                    link.state = PeerLinkState::WaitingWarmupTransfer;
                } else {
                    // Wait for the peer to warmup us.
                    link.state = PeerLinkState::WaitingPeerWarmup;
                }
            }
        }

        if (stale) {
            if (batch_id.has_value()) {
                engine_->freeBatchID(*batch_id);
            }
            engine_->closeSegment(segment_id);
            return false;
        }

        if (publish_up) {
            publishLinkUp(peer, segment_id, snap_epoch);
        }
        return true;
    }

    if (stage == Stage::PollWarmupTransfer) {
        const BatchID batch_id = *snap_batch_id;
        TransferStatus status;
        engine_->getTransferStatus(batch_id, 0, status);

        if (status.s == TransferStatusEnum::COMPLETED) {
            bool publish_up = false;
            bool committed = false;
            {
                std::lock_guard<std::mutex> lock(peers_mutex_);
                auto& link = peers_[peer];
                if (link.generation == snap_generation &&
                    link.state == PeerLinkState::WaitingWarmupTransfer &&
                    link.probe_batch_id == batch_id) {
                    link.probe_batch_id = std::nullopt;
                    link.state = PeerLinkState::Connected;
                    link.probe_backoff = PeerLink::kProbeBackoffMin;
                    snap_target_id = link.target_id;
                    snap_epoch = link.target_rank_epoch;
                    committed = true;
                    publish_up = true;
                }
            }
            if (!committed) {
                return false;
            }
            engine_->freeBatchID(batch_id);
            if (publish_up && snap_target_id.has_value()) {
                publishLinkUp(peer, *snap_target_id, snap_epoch);
            }
            return true;
        }

        if (status.s == TransferStatusEnum::FAILED) {
            std::optional<TransferMetadata::SegmentID> segment_to_close;
            bool committed = false;
            {
                std::lock_guard<std::mutex> lock(peers_mutex_);
                auto& link = peers_[peer];
                if (link.generation == snap_generation &&
                    link.state == PeerLinkState::WaitingWarmupTransfer &&
                    link.probe_batch_id == batch_id) {
                    link.probe_batch_id = std::nullopt;
                    segment_to_close = std::move(link.target_id);
                    link.target_id = std::nullopt;
                    link.state = PeerLinkState::Idle;
                    link.probe_backoff = std::min(link.probe_backoff * 2,
                                                  PeerLink::kProbeBackoffMax);
                    snap_warmup_addr = link.warmup_recv_addr;
                    committed = true;
                }
            }
            if (!committed) {
                return false;
            }
            LOG(WARNING) << "LinkManager: warmup rank " << rank_ << " -> "
                         << peer << " FAILED"
                         << " warmup_recv_addr=" << (void*)snap_warmup_addr
                         << " target_offset="
                         << (void*)(snap_warmup_addr + rank_ * sizeof(int32_t));
            engine_->freeBatchID(batch_id);
            if (segment_to_close.has_value()) {
                engine_->closeSegment(*segment_to_close);
            }
            return false;
        }
        return false;
    }

    if (stage == Stage::CheckPeerWarmup) {
        if (!warmup_recv_region_) {
            return false;
        }
        if (warmup_recv_region_[peer].load(std::memory_order_acquire) != 0) {
            // Consume the one-shot signal here.
            warmup_recv_region_[peer].store(0, std::memory_order_relaxed);
            bool publish_up = false;
            {
                std::lock_guard<std::mutex> lock(peers_mutex_);
                auto& link = peers_[peer];
                if (link.generation == snap_generation && link.is_candidate &&
                    link.state == PeerLinkState::WaitingPeerWarmup &&
                    link.target_id.has_value()) {
                    link.state = PeerLinkState::Connected;
                    link.probe_backoff = PeerLink::kProbeBackoffMin;
                    snap_target_id = link.target_id;
                    snap_epoch = link.target_rank_epoch;
                    publish_up = true;
                }
            }
            if (publish_up && snap_target_id.has_value()) {
                publishLinkUp(peer, *snap_target_id, snap_epoch);
                return true;
            }
        }
        return false;
    }

    return false;
}

}  // namespace mooncake
