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

#include "transport/rdma_transport/rdma_dc_context.h"

#include <glog/logging.h>
#ifdef USE_MLX5DV
#include <infiniband/mlx5dv.h>
#endif

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <random>
#include <sstream>
#include <utility>

#include "common.h"
#ifdef WITH_METRICS
#include "rail_metrics.h"
#endif
#include "transfer_metadata.h"
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_transport.h"

namespace mooncake {

namespace {

constexpr uint8_t kDcHopLimit = 64;
constexpr uint8_t kDcMinRnrTimer = 12;
constexpr uint8_t kDcRetryCount = 7;
constexpr uint8_t kDcRnrRetryCount = 7;

}  // namespace

int parseRdmaGidString(const std::string &gid_str, ibv_gid &gid_out) {
    if (gid_str.empty()) {
        LOG(ERROR) << "GID string is empty";
        return ERR_INVALID_ARGUMENT;
    }

    std::istringstream iss(":" + gid_str);
    for (size_t i = 0; i < sizeof(gid_out.raw); ++i) {
        if (iss.get() != ':') {
            LOG(ERROR) << "Invalid GID format at byte " << i
                       << ", peer_gid=" << gid_str;
            return ERR_INVALID_ARGUMENT;
        }

        uint32_t byte = 0;
        iss >> std::hex >> byte;

        if (iss.fail() || byte > 0xFF) {
            LOG(ERROR) << "Invalid GID format at byte " << i
                       << ", peer_gid=" << gid_str;
            return ERR_INVALID_ARGUMENT;
        }

        gid_out.raw[i] = static_cast<uint8_t>(byte);
    }

    char extra;
    if (iss.get(extra)) {
        LOG(ERROR) << "GID string has trailing data after 16 bytes"
                   << ", peer_gid=" << gid_str;
        return ERR_INVALID_ARGUMENT;
    }

    return 0;
}

uint64_t generateRandomDcKey() {
    std::random_device rd;
    std::seed_seq seq{rd(), rd(), rd(), rd()};
    std::mt19937_64 gen(seq);
    uint64_t key = gen();
    if (key == 0) key = 1;
    return key;
}

size_t selectDciIndex(RdmaDcDciSelection policy,
                      const std::string &peer_nic_path, size_t num_dci,
                      uint64_t &rr_counter) {
    if (num_dci == 0) return 0;
    if (policy == RdmaDcDciSelection::ROUND_ROBIN) {
        return static_cast<size_t>((rr_counter++) % num_dci);
    }
    return std::hash<std::string>{}(peer_nic_path) % num_dci;
}

size_t planDciBatchStriping(RdmaDcDciSelection policy,
                            const std::pair<size_t, int> *available_dcis,
                            size_t available_count, size_t requested,
                            int cq_remaining, DciBatchAssignment *out,
                            size_t max_out) {
    if (!available_dcis || available_count == 0 || requested == 0 ||
        cq_remaining <= 0 || !out || max_out == 0) {
        return 0;
    }

    if (policy == RdmaDcDciSelection::PEER_HASH) {
        for (size_t i = 0; i < available_count; ++i) {
            if (available_dcis[i].second <= 0) continue;
            const size_t cnt = std::min(
                {requested, static_cast<size_t>(available_dcis[i].second),
                 static_cast<size_t>(cq_remaining)});
            if (cnt == 0) return 0;
            out[0] = DciBatchAssignment{available_dcis[i].first, 0, cnt};
            return 1;
        }
        return 0;
    }

    const size_t limit = std::min(max_out, kMaxDciPerWorker);
    size_t indices[kMaxDciPerWorker]{};
    size_t caps[kMaxDciPerWorker]{};
    size_t alloc[kMaxDciPerWorker]{};
    size_t usable = 0;
    for (size_t i = 0; i < available_count && usable < limit; ++i) {
        if (available_dcis[i].second <= 0) continue;
        indices[usable] = available_dcis[i].first;
        caps[usable] = static_cast<size_t>(available_dcis[i].second);
        ++usable;
    }
    if (usable == 0) return 0;

    size_t remaining = std::min(requested, static_cast<size_t>(cq_remaining));
    while (remaining > 0) {
        size_t active_cnt = 0;
        for (size_t i = 0; i < usable; ++i) {
            if (alloc[i] < caps[i]) ++active_cnt;
        }
        if (active_cnt == 0) break;

        if (remaining < active_cnt) {
            for (size_t i = 0; i < usable && remaining > 0; ++i) {
                if (alloc[i] < caps[i]) {
                    ++alloc[i];
                    --remaining;
                }
            }
            break;
        }

        const size_t share = remaining / active_cnt;
        for (size_t i = 0; i < usable && remaining > 0; ++i) {
            if (alloc[i] < caps[i]) {
                const size_t give =
                    std::min({share, caps[i] - alloc[i], remaining});
                alloc[i] += give;
                remaining -= give;
            }
        }
    }

    size_t offset = 0;
    size_t out_count = 0;
    for (size_t i = 0; i < usable; ++i) {
        if (alloc[i] == 0) continue;
        out[out_count++] = DciBatchAssignment{indices[i], offset, alloc[i]};
        offset += alloc[i];
    }
    return out_count;
}

size_t contiguousSameTargetPrefix(
    const std::vector<Transport::Slice *> &slice_list, size_t max_count) {
    if (slice_list.empty() || max_count == 0) return 0;
    const size_t limit = std::min(slice_list.size(), max_count);
    const SegmentID target_id = slice_list.front()->target_id;
    size_t count = 1;
    while (count < limit && slice_list[count]->target_id == target_id) {
        ++count;
    }
    return count;
}

DcPeerCache::DcPeerCache(size_t max_entries)
    : ah_creator_([](const DcPeerKey &, const ibv_gid &) -> ibv_ah * {
          return nullptr;
      }),
      ah_destroyer_(
          [](ibv_ah *ah) -> int { return ah ? ibv_destroy_ah(ah) : 0; }),
      max_entries_(max_entries) {}

DcPeerCache::DcPeerCache(AhCreator creator, AhDestroyer destroyer,
                         size_t max_entries)
    : ah_creator_(std::move(creator)),
      ah_destroyer_(std::move(destroyer)),
      max_entries_(max_entries) {
    if (!ah_creator_) {
        ah_creator_ = [](const DcPeerKey &, const ibv_gid &) -> ibv_ah * {
            return nullptr;
        };
    }
    if (!ah_destroyer_) {
        ah_destroyer_ = [](ibv_ah *ah) -> int {
            return ah ? ibv_destroy_ah(ah) : 0;
        };
    }
}

DcPeerCache::~DcPeerCache() { clearForce(); }

void DcPeerCache::destroyAh(ibv_ah *ah) const {
    if (!ah || !ah_destroyer_) return;
    const int ret = ah_destroyer_(ah);
    if (ret) {
        LOG(ERROR) << "Failed to destroy RDMA DC AH: " << strerror(ret);
    }
}

void DcPeerCache::retireEntry(ActiveMap::iterator it) {
    auto &entry = it->second;
    if (entry) {
        if (entry->in_fifo) {
            if (hand_.has_value() && *hand_ == entry->fifo_it) {
                hand_ = (entry->fifo_it == fifo_list_.begin())
                            ? std::nullopt
                            : std::optional<FifoList::iterator>(
                                  std::prev(entry->fifo_it));
            }
            fifo_list_.erase(entry->fifo_it);
            entry->in_fifo = false;
        }
        if (entry->inflight == 0) {
            destroyAh(entry->ah);
            entry->ah = nullptr;
        } else {
            entry->retired = true;
            entry->retired_index = retired_.size();
            retired_.push_back(std::move(entry));
        }
    }
    active_.erase(it);
}

void DcPeerCache::evictOne() {
    if (fifo_list_.empty()) return;

    auto it = hand_.has_value() ? *hand_ : std::prev(fifo_list_.end());
    while (!fifo_list_.empty()) {
        auto map_it = active_.find(*it);
        if (map_it == active_.end() || !map_it->second) {
            auto dead = it;
            it = (dead == fifo_list_.begin()) ? std::prev(fifo_list_.end())
                                              : std::prev(dead);
            if (hand_.has_value() && *hand_ == dead) {
                hand_ =
                    (dead == fifo_list_.begin())
                        ? std::nullopt
                        : std::optional<FifoList::iterator>(std::prev(dead));
            }
            fifo_list_.erase(dead);
            if (fifo_list_.empty()) {
                hand_ = std::nullopt;
                return;
            }
            if (it == dead) {
                it = std::prev(fifo_list_.end());
            }
            continue;
        }
        if (map_it->second->visited) {
            map_it->second->visited = false;
            it = (it == fifo_list_.begin()) ? std::prev(fifo_list_.end())
                                            : std::prev(it);
            continue;
        }
        hand_ = (it == fifo_list_.begin())
                    ? std::nullopt
                    : std::optional<FifoList::iterator>(std::prev(it));
        retireEntry(map_it);
        return;
    }
}

DcPeerTarget *DcPeerCache::findActive(const std::string &peer_nic_path,
                                      Transport::SegmentID target_id) {
    auto it = active_.find(peer_nic_path);
    if (it == active_.end() || !it->second || it->second->retired ||
        !it->second->ah) {
        return nullptr;
    }
    DcPeerTarget *entry = it->second.get();
    if (!entry->has_target_id || entry->target_id != target_id) {
        return nullptr;
    }
    entry->visited = true;
    return entry;
}

DcPeerTarget *DcPeerCache::getOrResolve(const std::string &peer_nic_path,
                                        const DcPeerKey &key,
                                        const ibv_gid &peer_gid,
                                        RailCounters *rail_counters,
                                        Transport::SegmentID target_id) {
    auto it = active_.find(peer_nic_path);
    if (it != active_.end() && it->second) {
        if (it->second->key == key && !it->second->retired) {
            it->second->rail_counters = rail_counters;
            it->second->target_id = target_id;
            it->second->has_target_id = true;
            it->second->visited = true;
            return it->second.get();
        }
        retireEntry(it);
    }

    ibv_ah *ah = ah_creator_ ? ah_creator_(key, peer_gid) : nullptr;
    if (!ah) {
        return nullptr;
    }

    while (max_entries_ > 0 && active_.size() >= max_entries_) {
        const size_t before = active_.size();
        evictOne();
        if (active_.size() >= before) {
            break;
        }
    }

    auto entry = std::make_unique<DcPeerTarget>();
    entry->peer_nic_path = peer_nic_path;
    entry->key = key;
    entry->ah = ah;
    entry->inflight = 0;
    entry->retired = false;
    entry->visited = false;
    entry->rail_counters = rail_counters;
    entry->target_id = target_id;
    entry->has_target_id = true;
    fifo_list_.push_front(peer_nic_path);
    entry->fifo_it = fifo_list_.begin();
    entry->in_fifo = true;

    DcPeerTarget *raw = entry.get();
    active_.emplace(peer_nic_path, std::move(entry));
    return raw;
}

void DcPeerCache::onPost(DcPeerTarget *target) {
    if (!target) return;
    ++target->inflight;
}

void DcPeerCache::onComplete(DcPeerTarget *target) {
    if (!target) return;
    if (target->inflight == 0) {
        LOG(WARNING) << "DcPeerCache::onComplete called with zero inflight "
                     << "for peer " << target->peer_nic_path;
        return;
    }
    --target->inflight;
    if (target->retired && target->inflight == 0) {
        const size_t idx = target->retired_index;
        if (idx < retired_.size() && retired_[idx].get() == target) {
            destroyAh(target->ah);
            target->ah = nullptr;
            const size_t last = retired_.size() - 1;
            if (idx != last) {
                retired_[idx] = std::move(retired_[last]);
                retired_[idx]->retired_index = idx;
            }
            retired_.pop_back();
        }
    }
}

void DcPeerCache::invalidatePeer(const std::string &peer_nic_path) {
    auto it = active_.find(peer_nic_path);
    if (it != active_.end()) {
        retireEntry(it);
    }
}

void DcPeerCache::invalidateAll(uint64_t new_generation) {
    while (!active_.empty()) {
        retireEntry(active_.begin());
    }
    observed_generation_ = new_generation;
}

void DcPeerCache::syncGeneration(uint64_t global_generation) {
    if (observed_generation_ != global_generation) {
        invalidateAll(global_generation);
    }
}

void DcPeerCache::clearForce() {
    for (auto &kv : active_) {
        if (kv.second && kv.second->ah) {
            destroyAh(kv.second->ah);
            kv.second->ah = nullptr;
        }
    }
    active_.clear();
    fifo_list_.clear();
    hand_ = std::nullopt;
    for (auto &entry : retired_) {
        if (entry && entry->ah) {
            destroyAh(entry->ah);
            entry->ah = nullptr;
        }
    }
    retired_.clear();
}

DciRecoveryTable::DciRecoveryTable(int num_workers, size_t num_dci_per_worker,
                                   uint32_t max_attempts,
                                   uint64_t initial_backoff_ns,
                                   uint64_t max_backoff_ns) {
    reset(num_workers, num_dci_per_worker, max_attempts, initial_backoff_ns,
          max_backoff_ns);
}

void DciRecoveryTable::reset(int num_workers, size_t num_dci_per_worker,
                             uint32_t max_attempts, uint64_t initial_backoff_ns,
                             uint64_t max_backoff_ns) {
    max_recovery_attempts_ = max_attempts;
    initial_backoff_ns_ = initial_backoff_ns;
    max_backoff_ns_ = std::max(max_backoff_ns, initial_backoff_ns);
    if (num_workers <= 0 || num_dci_per_worker == 0) {
        num_workers_ = 0;
        num_dci_ = 0;
        states_.reset();
        meta_.clear();
        return;
    }
    num_workers_ = static_cast<size_t>(num_workers);
    num_dci_ = num_dci_per_worker;
    const size_t total = num_workers_ * num_dci_;
    states_ = std::make_unique<std::atomic<uint8_t>[]>(total);
    for (size_t i = 0; i < total; ++i) {
        states_[i].store(static_cast<uint8_t>(DciState::HEALTHY),
                         std::memory_order_relaxed);
    }
    meta_.assign(total, SlotMeta{});
}

DciState DciRecoveryTable::state(int worker_id, size_t dci_idx) const {
    if (!validIndices(worker_id, dci_idx) || !states_) {
        return DciState::HEALTHY;
    }
    return static_cast<DciState>(
        states_[index(worker_id, dci_idx)].load(std::memory_order_acquire));
}

bool DciRecoveryTable::isHealthy(int worker_id, size_t dci_idx) const {
    return state(worker_id, dci_idx) == DciState::HEALTHY;
}

bool DciRecoveryTable::isQuarantined(int worker_id, size_t dci_idx) const {
    return state(worker_id, dci_idx) == DciState::QUARANTINED;
}

bool DciRecoveryTable::requestDrain(int worker_id, size_t dci_idx) {
    if (!validIndices(worker_id, dci_idx) || !states_) return false;
    auto &cell = states_[index(worker_id, dci_idx)];
    uint8_t expected = static_cast<uint8_t>(DciState::HEALTHY);
    for (;;) {
        if (cell.compare_exchange_strong(
                expected, static_cast<uint8_t>(DciState::NEEDS_DRAIN),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            return true;
        }
        // A QP_FATAL can arrive while the slot is in RECOVERING (reset_to_rts
        // ran but HEALTHY is not published yet). Re-arm the drain from
        // RECOVERING as well so publishHealthy() leaves NEEDS_DRAIN instead of
        // hiding the error. Any other state already owns recovery.
        if (expected != static_cast<uint8_t>(DciState::HEALTHY) &&
            expected != static_cast<uint8_t>(DciState::RECOVERING)) {
            return false;
        }
    }
}

void DciRecoveryTable::requestDrainAll() {
    if (!states_) return;
    for (size_t w = 0; w < num_workers_; ++w) {
        for (size_t d = 0; d < num_dci_; ++d) {
            requestDrain(static_cast<int>(w), d);
        }
    }
}

bool DciRecoveryTable::hasPendingRecovery(int worker_id) const {
    if (worker_id < 0 || static_cast<size_t>(worker_id) >= num_workers_ ||
        !states_) {
        return false;
    }
    for (size_t d = 0; d < num_dci_; ++d) {
        const uint8_t raw =
            states_[index(worker_id, d)].load(std::memory_order_acquire);
        if (raw != static_cast<uint8_t>(DciState::HEALTHY) &&
            raw != static_cast<uint8_t>(DciState::QUARANTINED)) {
            return true;
        }
    }
    return false;
}

OwnedDciQp::OwnedDciQp(ibv_qp *qp, Destroyer destroyer)
    : qp_(qp), destroyer_(destroyer ? destroyer : &ibv_destroy_qp) {}

OwnedDciQp::~OwnedDciQp() { (void)reset(); }

OwnedDciQp::OwnedDciQp(OwnedDciQp &&other) noexcept
    : qp_(other.qp_),
      destroyer_(other.destroyer_ ? other.destroyer_ : &ibv_destroy_qp) {
    other.qp_ = nullptr;
}

OwnedDciQp &OwnedDciQp::operator=(OwnedDciQp &&other) noexcept {
    if (this != &other) {
        (void)reset();
        qp_ = other.qp_;
        destroyer_ = other.destroyer_ ? other.destroyer_ : &ibv_destroy_qp;
        other.qp_ = nullptr;
    }
    return *this;
}

int OwnedDciQp::reset(ibv_qp *new_qp) {
    int ret = 0;
    ibv_qp *old = qp_;
    qp_ = new_qp;
    if (old && old != new_qp) {
        const Destroyer fn = destroyer_ ? destroyer_ : &ibv_destroy_qp;
        if (fn(old) != 0) {
            PLOG(ERROR) << "RDMA DC: Failed to destroy DCI QP ("
                        << static_cast<const void *>(old) << ")";
            ret = ERR_CONTEXT;
        }
    }
    return ret;
}

bool resolveCachedDcPeerInfo(TransferMetadata &meta,
                             Transport::SegmentID target_id,
                             const std::string &peer_nic_path,
                             CachedDcPeerInfo &out, bool *segment_found) {
    out = CachedDcPeerInfo{};
    if (segment_found) *segment_found = false;

    const std::string peer_nic_name = getNicNameFromNicPath(peer_nic_path);
    auto segment_desc = meta.getCachedSegmentDescByID(target_id);
    if (!segment_desc) {
        const Transport::SegmentID cached_id =
            meta.getCachedSegmentID(getServerNameFromNicPath(peer_nic_path));
        if (cached_id != static_cast<Transport::SegmentID>(-1)) {
            segment_desc = meta.getCachedSegmentDescByID(cached_id);
        }
    }
    if (!segment_desc) {
        return false;
    }
    if (segment_found) *segment_found = true;

    for (const auto &dev : segment_desc->devices) {
        if (dev.name != peer_nic_name) continue;
        if (dev.dct_num == 0 || dev.dc_key == 0) {
            return false;
        }
        out.lid = dev.lid;
        out.gid = dev.gid;
        out.dct_num = dev.dct_num;
        out.dc_key = dev.dc_key;
        return true;
    }
    return false;
}

DctRecoveryController::DctRecoveryController(uint32_t max_attempts,
                                             uint64_t initial_backoff_ns,
                                             uint64_t max_backoff_ns)
    : max_attempts_(max_attempts),
      initial_backoff_ns_(initial_backoff_ns),
      max_backoff_ns_(std::max(max_backoff_ns, initial_backoff_ns)) {}

void DctRecoveryController::reset() {
    needs_recreate_ = false;
    needs_publish_ = false;
    exhausted_ = false;
    consecutive_failures_ = 0;
    next_retry_ns_ = 0;
}

void DctRecoveryController::markPending(bool needs_recreate,
                                        bool needs_publish) {
    if (needs_recreate) needs_recreate_ = true;
    if (needs_publish) needs_publish_ = true;
    exhausted_ = false;
    consecutive_failures_ = 0;
    next_retry_ns_ = 0;
}

uint64_t DctRecoveryController::computeBackoffNs(uint32_t failures) const {
    if (initial_backoff_ns_ == 0 || max_backoff_ns_ == 0) return 0;
    const uint32_t shift =
        failures > 1 ? std::min<uint32_t>(failures - 1, 20) : 0;
    uint64_t delay = initial_backoff_ns_;
    if (shift > 0 && delay <= (max_backoff_ns_ >> shift)) {
        delay <<= shift;
    } else if (shift > 0) {
        delay = max_backoff_ns_;
    }
    return std::min(delay, max_backoff_ns_);
}

DctRecoveryStatus DctRecoveryController::recordFailure(uint64_t now_ns) {
    ++consecutive_failures_;
    if (max_attempts_ > 0 && consecutive_failures_ >= max_attempts_) {
        next_retry_ns_ = 0;
        exhausted_ = true;
        return DctRecoveryStatus::kExhausted;
    }
    const uint64_t backoff = computeBackoffNs(consecutive_failures_);
    next_retry_ns_ =
        (UINT64_MAX - now_ns < backoff) ? UINT64_MAX : now_ns + backoff;
    return DctRecoveryStatus::kPending;
}

#ifdef USE_MLX5DV

struct RdmaDcContext::Impl {
    struct DciSlot {
        DciSlot() = default;
        ~DciSlot() { (void)destroy(); }
        DciSlot(const DciSlot &) = delete;
        DciSlot &operator=(const DciSlot &) = delete;

        int destroy() {
            qpx = nullptr;
            mqpx = nullptr;
            return qp.reset();
        }

        OwnedDciQp qp;
        ibv_qp_ex *qpx{nullptr};
        mlx5dv_qp_ex *mqpx{nullptr};
        uint32_t qp_num{0};
        std::atomic<int> wr_depth{0};
    };

    struct WorkerDcState {
        std::vector<std::unique_ptr<DciSlot>> dcis;
        std::unique_ptr<DcPeerCache> peer_cache;
        uint64_t rr_counter{0};
    };

    ibv_cq *dct_cq{nullptr};
    ibv_srq *dct_srq{nullptr};
    ibv_qp *dct_qp{nullptr};
    int max_wr_depth{0};
    DciRecoveryTable recovery_table;
    std::vector<std::unique_ptr<WorkerDcState>> workers;
};

namespace {

ibv_mtu effectiveDcMtu(const RdmaContext &context) {
    ibv_mtu mtu = context.activeMTU();
    if (globalConfig().mtu_length < mtu) {
        mtu = globalConfig().mtu_length;
    }
    return mtu;
}

int transitionDciToRts(RdmaContext &context, ibv_qp *qp, size_t dci_idx) {
    if (!qp) return ERR_INVALID_ARGUMENT;

    ibv_qp_attr attr = {};
    ibv_qp_init_attr init_attr = {};
    int cur_state = IBV_QPS_ERR;
    int ret = ibv_query_qp(qp, &attr, IBV_QP_STATE, &init_attr);
    if (ret == 0) {
        cur_state = attr.qp_state;
    } else {
        LOG(WARNING) << "RDMA DC: ibv_query_qp failed on DCI qpn=" << qp->qp_num
                     << ": " << strerror(ret) << "; proceeding to RESET";
    }

    if (cur_state != IBV_QPS_RESET) {
        attr = {};
        attr.qp_state = IBV_QPS_RESET;
        ret = ibv_modify_qp(qp, &attr, IBV_QP_STATE);
        if (ret) {
            LOG(ERROR) << "RDMA DC: Failed to modify DCI qpn=" << qp->qp_num
                       << " to RESET on " << context.deviceName() << ": "
                       << strerror(ret);
            return ERR_ENDPOINT;
        }
    }

    // RESET -> INIT: DCI must NOT include IBV_QP_ACCESS_FLAGS.
    attr = {};
    attr.qp_state = IBV_QPS_INIT;
    attr.pkey_index = globalConfig().pkey_index;
    attr.port_num = context.portNum();
    ret = ibv_modify_qp(qp, &attr,
                        IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT);
    if (ret) {
        LOG(ERROR) << "RDMA DC: Failed to modify DCI qpn=" << qp->qp_num
                   << " to INIT on " << context.deviceName() << ": "
                   << strerror(ret);
        return ERR_ENDPOINT;
    }

    // INIT -> RTR: DCI takes only IBV_QP_STATE | IBV_QP_PATH_MTU.
    attr = {};
    attr.qp_state = IBV_QPS_RTR;
    attr.path_mtu = effectiveDcMtu(context);
    ret = ibv_modify_qp(qp, &attr, IBV_QP_STATE | IBV_QP_PATH_MTU);
    if (ret) {
        LOG(ERROR) << "RDMA DC: Failed to modify DCI qpn=" << qp->qp_num
                   << " to RTR on " << context.deviceName() << ": "
                   << strerror(ret);
        return ERR_ENDPOINT;
    }

    // RTR -> RTS
    attr = {};
    attr.qp_state = IBV_QPS_RTS;
    attr.timeout = static_cast<uint8_t>(globalConfig().ib_timeout);
    attr.retry_cnt = kDcRetryCount;
    attr.rnr_retry = kDcRnrRetryCount;
    attr.sq_psn = 0;
    attr.max_rd_atomic = static_cast<uint8_t>(context.maxQpInitRdAtom());
    ret = ibv_modify_qp(qp, &attr,
                        IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT |
                            IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN |
                            IBV_QP_MAX_QP_RD_ATOMIC);
    if (ret) {
        LOG(ERROR) << "RDMA DC: Failed to modify DCI qpn=" << qp->qp_num
                   << " to RTS on " << context.deviceName() << ": "
                   << strerror(ret);
        return ERR_ENDPOINT;
    }

    if (globalConfig().mlx5_qp_lag_port_balance) {
        const uint8_t n = context.numLagPorts();
        if (n > 1) {
            const uint8_t target_port = static_cast<uint8_t>((dci_idx % n) + 1);
            const int lag_ret = mlx5dv_modify_qp_lag_port(qp, target_port);
            if (lag_ret) {
                LOG_FIRST_N(WARNING, 4)
                    << "[RDMA DC] mlx5dv_modify_qp_lag_port failed (dci_idx="
                    << dci_idx
                    << ", target_port=" << static_cast<int>(target_port)
                    << "): " << strerror(lag_ret);
            }
        }
    }

    return 0;
}

void failSliceList(std::vector<Transport::Slice *> &slice_list,
                   std::vector<Transport::Slice *> &failed_slice_list,
                   size_t count) {
    const size_t n = std::min(count, slice_list.size());
    for (size_t i = 0; i < n; ++i) {
        failed_slice_list.push_back(slice_list[i]);
    }
    slice_list.erase(slice_list.begin(),
                     slice_list.begin() + static_cast<ptrdiff_t>(n));
}

}  // namespace

RdmaDcContext::RdmaDcContext(RdmaContext &context)
    : context_(context), impl_(std::make_unique<Impl>()) {}

RdmaDcContext::~RdmaDcContext() {
    if (initialized() ||
        (impl_ && (impl_->dct_qp || impl_->dct_srq || impl_->dct_cq ||
                   !impl_->workers.empty()))) {
        deconstruct();
    }
}

int RdmaDcContext::construct(int num_workers, size_t num_dci_per_worker) {
    if (initialized()) {
        LOG(WARNING) << "RdmaDcContext already initialized on "
                     << context_.deviceName();
        return 0;
    }
    if (!context_.context() || !context_.pd()) {
        LOG(ERROR) << "Cannot construct RDMA DC context without open verbs "
                      "context/PD on "
                   << context_.deviceName();
        return ERR_CONTEXT;
    }
    if (!mlx5dv_is_supported(context_.context()->device)) {
        LOG(ERROR) << "RDMA DC requires an mlx5 device, unsupported device: "
                   << context_.deviceName();
        return ERR_NOT_IMPLEMENTED;
    }
    if (num_workers <= 0 || num_dci_per_worker == 0 ||
        context_.cqCount() < num_workers) {
        LOG(ERROR) << "Invalid RDMA DC parameters on " << context_.deviceName()
                   << ": num_workers=" << num_workers
                   << ", num_dci=" << num_dci_per_worker
                   << ", cq_count=" << context_.cqCount();
        return ERR_INVALID_ARGUMENT;
    }
    if (globalConfig().max_wr == 0) {
        LOG(ERROR) << "Invalid max_wr=0 for RDMA DC on "
                   << context_.deviceName();
        return ERR_INVALID_ARGUMENT;
    }

    dc_key_ = generateRandomDcKey();
    impl_->max_wr_depth = static_cast<int>(globalConfig().max_wr);
    impl_->recovery_table.reset(num_workers, num_dci_per_worker);

    const auto gid_snap = context_.gidSelection();
    ibv_gid local_gid = {};
    if (gid_snap.gid_index < 0 || parseRdmaGidString(gid_snap.gid, local_gid)) {
        LOG(ERROR) << "Invalid local GID selection for RDMA DC on "
                   << context_.deviceName()
                   << ": gid_index=" << gid_snap.gid_index
                   << ", gid=" << gid_snap.gid;
        return ERR_CONTEXT;
    }

    const int dct_ret = refreshLocalDct(gid_snap.gid_index, local_gid);
    if (dct_ret != 0) {
        deconstruct();
        return dct_ret;
    }

    const size_t max_ep =
        globalConfig().max_ep_per_ctx > 0
            ? static_cast<size_t>(globalConfig().max_ep_per_ctx)
            : kDefaultMaxPeerCacheEntries;
    const size_t per_worker_limit =
        std::max<size_t>(1, (max_ep + static_cast<size_t>(num_workers) - 1) /
                                static_cast<size_t>(num_workers));

    impl_->workers.resize(static_cast<size_t>(num_workers));
    for (int w = 0; w < num_workers; ++w) {
        auto worker = std::make_unique<Impl::WorkerDcState>();
        worker->peer_cache = std::make_unique<DcPeerCache>(
            [this](const DcPeerKey &key, const ibv_gid &peer_gid) -> ibv_ah * {
                ibv_ah_attr ah_attr = {};
                ah_attr.is_global = 1;
                ah_attr.dlid = static_cast<uint16_t>(key.lid);
                ah_attr.port_num = context_.portNum();
                ah_attr.src_path_bits = 0;
                ah_attr.static_rate = 0;
                ah_attr.grh.dgid = peer_gid;
                ah_attr.grh.sgid_index =
                    static_cast<uint8_t>(key.local_gid_index);
                ah_attr.grh.hop_limit = kDcHopLimit;
                if (globalConfig().ib_traffic_class >= 0) {
                    ah_attr.grh.traffic_class =
                        static_cast<uint8_t>(globalConfig().ib_traffic_class);
                }
                if (globalConfig().ib_service_level >= 0) {
                    ah_attr.sl =
                        static_cast<uint8_t>(globalConfig().ib_service_level);
                }
                ibv_ah *ah = ibv_create_ah(context_.pd(), &ah_attr);
                if (!ah) {
                    PLOG_EVERY_N(ERROR, 100)
                        << "RDMA DC: ibv_create_ah failed on "
                        << context_.deviceName() << " (lid=" << key.lid
                        << ", gid=" << key.gid << ")";
                }
                return ah;
            },
            [](ibv_ah *ah) -> int { return ah ? ibv_destroy_ah(ah) : 0; },
            per_worker_limit);

        ibv_cq *cq = context_.cq(context_.cqIndexForPostingThread(w));
        if (!cq) {
            LOG(ERROR) << "Missing CQ for RDMA DC worker " << w << " on "
                       << context_.deviceName();
            deconstruct();
            return ERR_CONTEXT;
        }

        worker->dcis.reserve(num_dci_per_worker);
        auto &worker_ref = *worker;
        impl_->workers[static_cast<size_t>(w)] = std::move(worker);

        for (size_t d = 0; d < num_dci_per_worker; ++d) {
            auto slot = std::make_unique<Impl::DciSlot>();

            ibv_qp_init_attr_ex qp_attr = {};
            qp_attr.qp_type = IBV_QPT_DRIVER;
            qp_attr.pd = context_.pd();
            qp_attr.send_cq = cq;
            qp_attr.recv_cq = cq;
            qp_attr.cap.max_send_wr =
                static_cast<uint32_t>(impl_->max_wr_depth);
            qp_attr.cap.max_recv_wr = 0;
            qp_attr.cap.max_send_sge = 1;
            qp_attr.cap.max_recv_sge = 0;
            qp_attr.cap.max_inline_data = 0;
            qp_attr.sq_sig_all = 0;
            qp_attr.send_ops_flags =
                IBV_QP_EX_WITH_RDMA_READ | IBV_QP_EX_WITH_RDMA_WRITE;
            qp_attr.comp_mask =
                IBV_QP_INIT_ATTR_PD | IBV_QP_INIT_ATTR_SEND_OPS_FLAGS;

            mlx5dv_qp_init_attr dv_attr = {};
            dv_attr.comp_mask = MLX5DV_QP_INIT_ATTR_MASK_DC |
                                MLX5DV_QP_INIT_ATTR_MASK_QP_CREATE_FLAGS;
            dv_attr.create_flags = MLX5DV_QP_CREATE_DISABLE_SCATTER_TO_CQE;
            dv_attr.dc_init_attr.dc_type = MLX5DV_DCTYPE_DCI;

            slot->qp.reset(
                mlx5dv_create_qp(context_.context(), &qp_attr, &dv_attr));
            if (!slot->qp) {
                const int err = errno;
                LOG(ERROR) << "RDMA DC: failed to create DCI (worker=" << w
                           << ", dci=" << d << ") on " << context_.deviceName()
                           << ": " << strerror(err);
                slot.reset();
                deconstruct();
                return err == EOPNOTSUPP ? ERR_NOT_IMPLEMENTED : ERR_CONTEXT;
            }

            slot->qpx = ibv_qp_to_qp_ex(slot->qp.get());
            slot->mqpx =
                slot->qpx ? mlx5dv_qp_ex_from_ibv_qp_ex(slot->qpx) : nullptr;
            if (!slot->qpx || !slot->mqpx || !slot->mqpx->wr_set_dc_addr) {
                LOG(ERROR) << "RDMA DC: DCI does not expose mlx5dv_qp_ex DC "
                              "send ops on "
                           << context_.deviceName();
                slot.reset();
                deconstruct();
                return ERR_NOT_IMPLEMENTED;
            }
            slot->qp_num = slot->qp.get()->qp_num;

            const int rts_ret = transitionDciToRts(context_, slot->qp.get(), d);
            if (rts_ret != 0) {
                slot.reset();
                deconstruct();
                return rts_ret;
            }

            worker_ref.dcis.push_back(std::move(slot));
        }
    }

    initialized_.store(true, std::memory_order_release);
    return 0;
}

int RdmaDcContext::deconstruct() {
    initialized_.store(false, std::memory_order_release);
    dct_recovery_.reset();
    dct_recovery_pending_.store(false, std::memory_order_release);
    int ret = 0;

    if (!impl_) return 0;

    for (auto &worker : impl_->workers) {
        if (!worker) continue;
        for (auto &slot : worker->dcis) {
            if (slot && slot->destroy() != 0) {
                LOG(ERROR) << "RDMA DC: Failed to destroy DCI qp_num="
                           << slot->qp_num << " on " << context_.deviceName();
                ret = ERR_CONTEXT;
            }
        }
        worker->dcis.clear();
        if (worker->peer_cache) {
            worker->peer_cache->clearForce();
        }
    }
    impl_->workers.clear();
    impl_->recovery_table.reset(0, 0);

    {
        std::lock_guard<std::mutex> guard(dct_mutex_);
        dct_num_.store(0, std::memory_order_release);
        if (impl_->dct_qp) {
            if (ibv_destroy_qp(impl_->dct_qp)) {
                PLOG(ERROR) << "RDMA DC: Failed to destroy DCT QP on "
                            << context_.deviceName();
                ret = ERR_CONTEXT;
            }
            impl_->dct_qp = nullptr;
        }
        if (impl_->dct_srq) {
            if (ibv_destroy_srq(impl_->dct_srq)) {
                PLOG(ERROR) << "RDMA DC: Failed to destroy DCT SRQ on "
                            << context_.deviceName();
                ret = ERR_CONTEXT;
            }
            impl_->dct_srq = nullptr;
        }
        if (impl_->dct_cq) {
            if (ibv_destroy_cq(impl_->dct_cq)) {
                PLOG(ERROR) << "RDMA DC: Failed to destroy DCT CQ on "
                            << context_.deviceName();
                ret = ERR_CONTEXT;
            }
            impl_->dct_cq = nullptr;
        }
    }

    return ret;
}

size_t RdmaDcContext::getTotalQPNumber() const {
    if (!initialized() || !impl_) return 0;
    size_t total = dctNum() != 0 ? 1 : 0;
    for (const auto &worker : impl_->workers) {
        if (worker) total += worker->dcis.size();
    }
    return total;
}

int RdmaDcContext::refreshLocalDct(int gid_index, const ibv_gid &local_gid) {
    if (!impl_ || !context_.context() || !context_.pd()) {
        return ERR_CONTEXT;
    }
    if (gid_index < 0 || dc_key_ == 0) {
        return ERR_INVALID_ARGUMENT;
    }

    std::lock_guard<std::mutex> guard(dct_mutex_);
    if (!impl_->dct_cq) {
        impl_->dct_cq =
            ibv_create_cq(context_.context(), 16, nullptr, nullptr, 0);
        if (!impl_->dct_cq) {
            PLOG(ERROR) << "RDMA DC: Failed to create DCT CQ on "
                        << context_.deviceName();
            return ERR_CONTEXT;
        }
    }
    if (!impl_->dct_srq) {
        ibv_srq_init_attr srq_attr = {};
        srq_attr.attr.max_wr = 1;
        srq_attr.attr.max_sge = 1;
        impl_->dct_srq = ibv_create_srq(context_.pd(), &srq_attr);
        if (!impl_->dct_srq) {
            PLOG(ERROR) << "RDMA DC: Failed to create DCT SRQ on "
                        << context_.deviceName();
            return ERR_CONTEXT;
        }
    }

    // DCT creation requires comp_mask == IBV_QP_INIT_ATTR_PD only.
    ibv_qp_init_attr_ex qp_attr = {};
    qp_attr.qp_type = IBV_QPT_DRIVER;
    qp_attr.pd = context_.pd();
    qp_attr.srq = impl_->dct_srq;
    qp_attr.send_cq = impl_->dct_cq;
    qp_attr.recv_cq = impl_->dct_cq;
    qp_attr.comp_mask = IBV_QP_INIT_ATTR_PD;

    mlx5dv_qp_init_attr dv_attr = {};
    dv_attr.comp_mask = MLX5DV_QP_INIT_ATTR_MASK_DC;
    dv_attr.dc_init_attr.dc_type = MLX5DV_DCTYPE_DCT;
    dv_attr.dc_init_attr.dct_access_key = dc_key_;

    ibv_qp *qp = mlx5dv_create_qp(context_.context(), &qp_attr, &dv_attr);
    if (!qp) {
        const int err = errno;
        LOG(ERROR) << "RDMA DC: Failed to create DCT on "
                   << context_.deviceName() << ": " << strerror(err);
        return err == EOPNOTSUPP ? ERR_NOT_IMPLEMENTED : ERR_CONTEXT;
    }

    ibv_qp_attr attr = {};
    attr.qp_state = IBV_QPS_INIT;
    attr.pkey_index = globalConfig().pkey_index;
    attr.port_num = context_.portNum();
    attr.qp_access_flags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ |
                           IBV_ACCESS_REMOTE_WRITE;
    if (context_.supportsRdmaAtomic()) {
        attr.qp_access_flags |= IBV_ACCESS_REMOTE_ATOMIC;
    }
    int ret = ibv_modify_qp(
        qp, &attr,
        IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
    if (ret) {
        LOG(ERROR) << "RDMA DC: Failed to modify DCT to INIT on "
                   << context_.deviceName() << ": " << strerror(ret);
        ibv_destroy_qp(qp);
        return ERR_CONTEXT;
    }

    attr = {};
    attr.qp_state = IBV_QPS_RTR;
    attr.path_mtu = effectiveDcMtu(context_);
    attr.min_rnr_timer = kDcMinRnrTimer;
    attr.ah_attr.is_global = 1;
    attr.ah_attr.port_num = context_.portNum();
    attr.ah_attr.dlid = static_cast<uint16_t>(context_.lid());
    attr.ah_attr.grh.dgid = local_gid;
    attr.ah_attr.grh.sgid_index = static_cast<uint8_t>(gid_index);
    attr.ah_attr.grh.hop_limit = kDcHopLimit;
    if (globalConfig().ib_traffic_class >= 0) {
        attr.ah_attr.grh.traffic_class =
            static_cast<uint8_t>(globalConfig().ib_traffic_class);
    }
    if (globalConfig().ib_service_level >= 0) {
        attr.ah_attr.sl = static_cast<uint8_t>(globalConfig().ib_service_level);
    }
    ret = ibv_modify_qp(
        qp, &attr,
        IBV_QP_STATE | IBV_QP_MIN_RNR_TIMER | IBV_QP_AV | IBV_QP_PATH_MTU);
    if (ret) {
        LOG(ERROR) << "RDMA DC: Failed to modify DCT to RTR on "
                   << context_.deviceName() << ": " << strerror(ret);
        ibv_destroy_qp(qp);
        return ERR_CONTEXT;
    }

    // rdma-core populates qp->qp_num with the hardware dctn only on INIT ->
    // RTR.
    const uint32_t new_dctn = qp->qp_num;
    if (new_dctn == 0) {
        LOG(ERROR) << "RDMA DC: DCT returned invalid dctn=0 on "
                   << context_.deviceName();
        ibv_destroy_qp(qp);
        return ERR_CONTEXT;
    }

    ibv_qp *old_qp = impl_->dct_qp;
    impl_->dct_qp = qp;
    dct_num_.store(new_dctn, std::memory_order_release);
    if (old_qp && ibv_destroy_qp(old_qp)) {
        LOG(WARNING) << "RDMA DC: Failed to destroy superseded DCT QP on "
                     << context_.deviceName();
    }

    invalidateAllPeers();
    return 0;
}

void RdmaDcContext::invalidateAllPeers() {
    peer_cache_generation_.fetch_add(1, std::memory_order_release);
}

int RdmaDcContext::drainAllDcis() {
    invalidateAllPeers();
    if (impl_) {
        impl_->recovery_table.requestDrainAll();
    }
    return 0;
}

int RdmaDcContext::submitPostSend(
    int worker_id, const std::string &peer_nic_path,
    std::vector<Transport::Slice *> &slice_list,
    std::vector<Transport::Slice *> &failed_slice_list, size_t max_count) {
    if (slice_list.empty() || max_count == 0) return 0;

    const SegmentID target_id = slice_list.front()->target_id;
    // The worker queue is keyed by peer_nic_path alone, so one call can see
    // slices for a different target_id (for example after a peer restarts on
    // the same NIC with a new SegmentID). Only post the contiguous prefix
    // that shares the first slice's target_id; leave the rest queued.
    const size_t requested = contiguousSameTargetPrefix(slice_list, max_count);

    if (!initialized() || !impl_ || worker_id < 0 ||
        static_cast<size_t>(worker_id) >= impl_->workers.size()) {
        failSliceList(slice_list, failed_slice_list, requested);
        return ERR_ENDPOINT;
    }

    auto &worker = impl_->workers[static_cast<size_t>(worker_id)];
    if (!worker || worker->dcis.empty() || !worker->peer_cache) {
        failSliceList(slice_list, failed_slice_list, requested);
        return ERR_ENDPOINT;
    }

    worker->peer_cache->syncGeneration(
        peer_cache_generation_.load(std::memory_order_acquire));

    DcPeerTarget *target =
        worker->peer_cache->findActive(peer_nic_path, target_id);
    if (!target) {
        auto meta = context_.engine().meta();
        CachedDcPeerInfo peer_info;
        bool segment_found = false;
        if (!meta || !resolveCachedDcPeerInfo(*meta, target_id, peer_nic_path,
                                              peer_info, &segment_found)) {
            if (!segment_found) {
                LOG_EVERY_N(WARNING, 100)
                    << "RDMA DC: cached metadata missing for peer NIC "
                    << peer_nic_path
                    << "; failing slice for asynchronous metadata refresh";
            } else {
                LOG_EVERY_N(ERROR, 100)
                    << "RDMA DC: peer NIC " << peer_nic_path
                    << " does not advertise valid DCT metadata "
                       "(dct_num/dc_key); ensure remote peer enables "
                       "MC_USE_RDMA_DC";
            }
            failSliceList(slice_list, failed_slice_list, requested);
            return ERR_ENDPOINT;
        }

        ibv_gid peer_gid = {};
        if (parseRdmaGidString(peer_info.gid, peer_gid) != 0) {
            failSliceList(slice_list, failed_slice_list, requested);
            return ERR_INVALID_ARGUMENT;
        }

        const int local_gid_index = context_.gidIndex();
        if (local_gid_index < 0) {
            LOG_EVERY_N(ERROR, 100)
                << "RDMA DC: invalid local gid_index=" << local_gid_index
                << " on " << context_.deviceName();
            failSliceList(slice_list, failed_slice_list, requested);
            return ERR_CONTEXT;
        }

        const DcPeerKey peer_key{peer_info.lid, peer_info.gid,
                                 peer_info.dct_num, peer_info.dc_key,
                                 local_gid_index};
        RailCounters *rail_counters = nullptr;
#ifdef WITH_METRICS
        if (auto *registry = RailMetricsRegistry::instanceIfEnabled()) {
            rail_counters =
                registry->getOrAdd(context_.deviceName(), peer_nic_path);
        }
#endif

        target = worker->peer_cache->getOrResolve(
            peer_nic_path, peer_key, peer_gid, rail_counters, target_id);
        if (!target || !target->ah) {
            failSliceList(slice_list, failed_slice_list, requested);
            return ERR_ENDPOINT;
        }
    }

    const size_t num_dci = worker->dcis.size();
    const RdmaDcDciSelection policy = globalConfig().rdma_dc_dci_selection;
    const size_t start_dci =
        policy == RdmaDcDciSelection::ROUND_ROBIN
            ? (num_dci > 0 ? static_cast<size_t>(worker->rr_counter % num_dci)
                           : 0)
            : selectDciIndex(policy, peer_nic_path, num_dci,
                             worker->rr_counter);

    std::pair<size_t, int> avail_dcis[kMaxDciPerWorker];
    size_t avail_count = 0;
    bool any_healthy = false;
    bool any_recoverable = false;
    for (size_t offset = 0; offset < num_dci; ++offset) {
        const size_t idx = (start_dci + offset) % num_dci;
        const DciState st = impl_->recovery_table.state(worker_id, idx);
        if (st != DciState::HEALTHY) {
            if (st != DciState::QUARANTINED) {
                any_recoverable = true;
            }
            continue;
        }
        any_healthy = true;
        const int depth =
            worker->dcis[idx]->wr_depth.load(std::memory_order_relaxed);
        const int avail = impl_->max_wr_depth - depth;
        if (avail > 0 && avail_count < kMaxDciPerWorker) {
            avail_dcis[avail_count++] = {idx, avail};
        }
    }

    if (!any_healthy) {
        if (!any_recoverable) {
            failSliceList(slice_list, failed_slice_list, requested);
            return ERR_ENDPOINT;
        }
        return 0;
    }
    if (avail_count == 0) {
        return 0;
    }

    const int cq_index = context_.cqIndexForPostingThread(worker_id);
    std::atomic<int> *cq_outstanding = context_.cqOutstandingCount(cq_index);
    const int cq_remaining = static_cast<int>(globalConfig().max_cqe) -
                             cq_outstanding->load(std::memory_order_relaxed);
    if (cq_remaining <= 0) {
        return 0;
    }

    DciBatchAssignment plan[kMaxDciPerWorker];
    const size_t plan_count =
        planDciBatchStriping(policy, avail_dcis, avail_count, requested,
                             cq_remaining, plan, kMaxDciPerWorker);
    if (plan_count == 0) {
        return 0;
    }
    if (policy == RdmaDcDciSelection::ROUND_ROBIN) {
        worker->rr_counter +=
            plan[plan_count - 1].start + plan[plan_count - 1].count;
    }

    const int64_t post_ts = getCurrentTimeInNano();
    size_t consumed_end = 0;
    for (size_t p = 0; p < plan_count; ++p) {
        const DciBatchAssignment &part = plan[p];
        auto &slot = worker->dcis[part.dci_index];
        const size_t end = part.start + part.count;

        for (size_t i = part.start; i < end; ++i) {
            auto *slice = slice_list[i];
            slice->rdma.endpoint = nullptr;
            slice->rdma.dc_target = target;
            slice->rdma.auto_gid_token = {};
            slice->rdma.qp_depth = &slot->wr_depth;
            slice->rdma.qp_index = static_cast<int>(part.dci_index);
            slice->ts = post_ts;
            slice->status = Transport::Slice::POSTED;
        }

        slot->wr_depth.fetch_add(static_cast<int>(part.count),
                                 std::memory_order_acq_rel);
        cq_outstanding->fetch_add(static_cast<int>(part.count),
                                  std::memory_order_acq_rel);
        for (size_t i = 0; i < part.count; ++i) {
            worker->peer_cache->onPost(target);
        }
        context_.trackPostedSlices(slice_list, part.start, part.count);

        ibv_wr_start(slot->qpx);
        for (size_t i = part.start; i < end; ++i) {
            auto *slice = slice_list[i];
            slot->qpx->wr_id = reinterpret_cast<uint64_t>(slice);
            slot->qpx->wr_flags = IBV_SEND_SIGNALED;
            if (slice->opcode == Transport::TransferRequest::READ) {
                ibv_wr_rdma_read(slot->qpx, slice->rdma.dest_rkey,
                                 slice->rdma.dest_addr);
            } else {
                ibv_wr_rdma_write(slot->qpx, slice->rdma.dest_rkey,
                                  slice->rdma.dest_addr);
            }
            mlx5dv_wr_set_dc_addr(slot->mqpx, target->ah, target->key.dct_num,
                                  target->key.dc_key);
            ibv_wr_set_sge(slot->qpx, slice->rdma.source_lkey,
                           reinterpret_cast<uint64_t>(slice->source_addr),
                           static_cast<uint32_t>(slice->length));
        }
        const int rc = ibv_wr_complete(slot->qpx);
        if (rc != 0) {
            LOG(ERROR) << "RDMA DC: ibv_wr_complete failed on "
                       << context_.deviceName() << " (worker=" << worker_id
                       << ", dci=" << part.dci_index
                       << ", peer=" << peer_nic_path << "): " << strerror(rc);
            context_.untrackPostedSlices(slice_list, part.start, part.count);
            slot->wr_depth.fetch_sub(static_cast<int>(part.count),
                                     std::memory_order_acq_rel);
            cq_outstanding->fetch_sub(static_cast<int>(part.count),
                                      std::memory_order_acq_rel);
            for (size_t i = part.start; i < end; ++i) {
                auto *slice = slice_list[i];
                worker->peer_cache->onComplete(target);
                slice->rdma.dc_target = nullptr;
                slice->rdma.qp_depth = nullptr;
                failed_slice_list.push_back(slice);
            }
            impl_->recovery_table.requestDrain(worker_id, part.dci_index);
            slice_list.erase(slice_list.begin(),
                             slice_list.begin() + static_cast<ptrdiff_t>(end));
            return ERR_ENDPOINT;
        }
        consumed_end = end;
    }

    slice_list.erase(slice_list.begin(),
                     slice_list.begin() + static_cast<ptrdiff_t>(consumed_end));
    return 0;
}

void RdmaDcContext::onSliceCompleted(int worker_id, Transport::Slice *slice) {
    if (!slice) return;
    auto *target = static_cast<DcPeerTarget *>(slice->rdma.dc_target);
    slice->rdma.dc_target = nullptr;
    if (!target || !impl_ || worker_id < 0 ||
        static_cast<size_t>(worker_id) >= impl_->workers.size()) {
        return;
    }
    auto &worker = impl_->workers[static_cast<size_t>(worker_id)];
    if (worker && worker->peer_cache) {
        worker->peer_cache->onComplete(target);
    }
}

void RdmaDcContext::onDciWcError(int worker_id, int dci_index,
                                 const std::string &peer_nic_path) {
    if (!impl_ || dci_index < 0) return;
    if (impl_->recovery_table.requestDrain(worker_id,
                                           static_cast<size_t>(dci_index))) {
        LOG(WARNING) << "RDMA DC: scheduling DCI recovery on "
                     << context_.deviceName() << " (worker=" << worker_id
                     << ", dci=" << dci_index << ", peer=" << peer_nic_path
                     << ")";
    }
    if (worker_id >= 0 &&
        static_cast<size_t>(worker_id) < impl_->workers.size()) {
        auto &worker = impl_->workers[static_cast<size_t>(worker_id)];
        if (worker && worker->peer_cache) {
            worker->peer_cache->invalidatePeer(peer_nic_path);
        }
    }
}

void RdmaDcContext::processDciRecovery(int worker_id) {
    if (!impl_ || worker_id < 0 ||
        static_cast<size_t>(worker_id) >= impl_->workers.size()) {
        return;
    }
    if (!impl_->recovery_table.hasPendingRecovery(worker_id)) {
        return;
    }
    auto &worker = impl_->workers[static_cast<size_t>(worker_id)];
    if (!worker) return;

    bool already_quarantined[kMaxDciPerWorker] = {};
    const size_t tracked_dcis = std::min(worker->dcis.size(), kMaxDciPerWorker);
    for (size_t d = 0; d < tracked_dcis; ++d) {
        already_quarantined[d] =
            impl_->recovery_table.isQuarantined(worker_id, d);
    }

    impl_->recovery_table.processWorker(
        worker_id, static_cast<uint64_t>(getCurrentTimeInNano()),
        [&worker](size_t dci_idx) -> int {
            if (dci_idx >= worker->dcis.size() || !worker->dcis[dci_idx]) {
                return 0;
            }
            return worker->dcis[dci_idx]->wr_depth.load(
                std::memory_order_acquire);
        },
        [this, &worker](size_t dci_idx) -> int {
            if (dci_idx >= worker->dcis.size() || !worker->dcis[dci_idx] ||
                !worker->dcis[dci_idx]->qp) {
                return 0;
            }
            ibv_qp_attr attr = {};
            attr.qp_state = IBV_QPS_ERR;
            const int ret = ibv_modify_qp(worker->dcis[dci_idx]->qp.get(),
                                          &attr, IBV_QP_STATE);
            if (ret && ret != EINVAL) {
                LOG(WARNING) << "RDMA DC: failed to transition DCI qpn="
                             << worker->dcis[dci_idx]->qp_num << " to ERR on "
                             << context_.deviceName() << ": " << strerror(ret);
                return ERR_ENDPOINT;
            }
            return 0;
        },
        [this, &worker](size_t dci_idx) -> int {
            if (dci_idx >= worker->dcis.size() || !worker->dcis[dci_idx] ||
                !worker->dcis[dci_idx]->qp) {
                return ERR_INVALID_ARGUMENT;
            }
            return transitionDciToRts(context_, worker->dcis[dci_idx]->qp.get(),
                                      dci_idx);
        });

    for (size_t d = 0; d < tracked_dcis; ++d) {
        if (!already_quarantined[d] &&
            impl_->recovery_table.isQuarantined(worker_id, d)) {
            LOG(ERROR) << "RDMA DC: quarantining DCI qpn="
                       << worker->dcis[d]->qp_num << " on "
                       << context_.deviceName() << " (worker=" << worker_id
                       << ", dci=" << d << ") after repeated recovery failures";
        }
    }
}

bool RdmaDcContext::hasPendingRecovery(int worker_id) const {
    if (!impl_) return false;
    return impl_->recovery_table.hasPendingRecovery(worker_id);
}

bool RdmaDcContext::hasPendingDctRecovery() const {
    return dct_recovery_pending_.load(std::memory_order_acquire);
}

void RdmaDcContext::clearPendingDctRecovery() {
    dct_recovery_.reset();
    dct_recovery_pending_.store(false, std::memory_order_release);
}

DctRecoveryStatus RdmaDcContext::processPendingDctRecovery(uint64_t now_ns) {
    if (!initialized() || !impl_) {
        clearPendingDctRecovery();
        return DctRecoveryStatus::kIdle;
    }

    const bool was_exhausted = dct_recovery_.isExhausted();
    const DctRecoveryStatus status = dct_recovery_.step(
        now_ns,
        [this]() -> int {
            const auto gid_snap = context_.gidSelection();
            ibv_gid local_gid = {};
            if (gid_snap.gid_index < 0 ||
                parseRdmaGidString(gid_snap.gid, local_gid) != 0) {
                LOG(ERROR) << "RDMA DC: invalid GID during DCT recovery on "
                           << context_.deviceName()
                           << " (gid_index=" << gid_snap.gid_index
                           << ", gid=" << gid_snap.gid << ")";
                return ERR_CONTEXT;
            }
            return refreshLocalDct(gid_snap.gid_index, local_gid);
        },
        [this]() -> int {
            const auto g = context_.gidSelection();
            const int ret = context_.engine().refreshLocalDeviceDesc(
                context_.deviceName(), context_.lid(), g.gid, dctNum(),
                dcKey());
            if (ret != 0) {
                LOG(ERROR) << "RDMA DC: failed to publish recovered DCT "
                              "descriptor on "
                           << context_.deviceName() << ", ret=" << ret;
            }
            return ret;
        });

    dct_recovery_pending_.store(dct_recovery_.hasPending(),
                                std::memory_order_release);
    if (!was_exhausted && status == DctRecoveryStatus::kExhausted) {
        LOG(ERROR) << "RDMA DC: exhausted local DCT metadata recovery attempts "
                      "on "
                   << context_.deviceName() << "; keeping context unavailable";
    }
    return status;
}

QpFatalEventResult RdmaDcContext::onQpFatalAsyncEvent(uint32_t qp_num) {
    if (!initialized() || !impl_ || qp_num == 0) {
        return QpFatalEventResult::kIgnored;
    }

    for (size_t w = 0; w < impl_->workers.size(); ++w) {
        const auto &worker = impl_->workers[w];
        if (!worker) continue;
        for (size_t d = 0; d < worker->dcis.size(); ++d) {
            if (worker->dcis[d] && worker->dcis[d]->qp_num == qp_num) {
                LOG(ERROR) << "RDMA DC: async QP fatal event on DCI qpn="
                           << qp_num << " (device=" << context_.deviceName()
                           << ", worker=" << w << ", dci=" << d << ")";
                impl_->recovery_table.requestDrain(static_cast<int>(w), d);
                return QpFatalEventResult::kDciRecoveryScheduled;
            }
        }
    }

    if (qp_num == dctNum()) {
        LOG(ERROR) << "RDMA DC: async QP fatal event on local DCT dctn="
                   << qp_num << " on " << context_.deviceName()
                   << "; recreating DCT";
        dct_recovery_.markPending(true, true);
        dct_recovery_pending_.store(true, std::memory_order_release);
        const DctRecoveryStatus status = processPendingDctRecovery(
            static_cast<uint64_t>(getCurrentTimeInNano()));
        return status == DctRecoveryStatus::kRecovered
                   ? QpFatalEventResult::kLocalDctRecovered
                   : QpFatalEventResult::kLocalDctRecoveryPending;
    }
    return QpFatalEventResult::kIgnored;
}

#ifdef WITH_METRICS
RailCounters *RdmaDcContext::railCountersForSlice(
    const Transport::Slice *slice) const {
    if (!slice || !slice->rdma.dc_target) return nullptr;
    return static_cast<const DcPeerTarget *>(slice->rdma.dc_target)
        ->rail_counters;
}
#endif

#else  // !USE_MLX5DV

struct RdmaDcContext::Impl {};

RdmaDcContext::RdmaDcContext(RdmaContext &context)
    : context_(context), impl_(std::make_unique<Impl>()) {}

RdmaDcContext::~RdmaDcContext() = default;

int RdmaDcContext::construct(int, size_t) {
    LOG(ERROR) << "RDMA DC support was not compiled in; rebuild with "
                  "-DUSE_MLX5DV=ON";
    return ERR_NOT_IMPLEMENTED;
}

int RdmaDcContext::deconstruct() {
    initialized_.store(false, std::memory_order_release);
    dct_num_.store(0, std::memory_order_release);
    return 0;
}

size_t RdmaDcContext::getTotalQPNumber() const { return 0; }

int RdmaDcContext::refreshLocalDct(int, const ibv_gid &) {
    return ERR_NOT_IMPLEMENTED;
}

void RdmaDcContext::invalidateAllPeers() {
    peer_cache_generation_.fetch_add(1, std::memory_order_release);
}

int RdmaDcContext::drainAllDcis() { return 0; }

int RdmaDcContext::submitPostSend(
    int, const std::string &, std::vector<Transport::Slice *> &slice_list,
    std::vector<Transport::Slice *> &failed_slice_list, size_t max_count) {
    const size_t n = std::min(slice_list.size(), max_count);
    for (size_t i = 0; i < n; ++i) {
        failed_slice_list.push_back(slice_list[i]);
    }
    slice_list.erase(slice_list.begin(),
                     slice_list.begin() + static_cast<ptrdiff_t>(n));
    return ERR_NOT_IMPLEMENTED;
}

void RdmaDcContext::onSliceCompleted(int, Transport::Slice *) {}

void RdmaDcContext::onDciWcError(int, int, const std::string &) {}

void RdmaDcContext::processDciRecovery(int) {}

bool RdmaDcContext::hasPendingRecovery(int) const { return false; }

QpFatalEventResult RdmaDcContext::onQpFatalAsyncEvent(uint32_t) {
    return QpFatalEventResult::kIgnored;
}

bool RdmaDcContext::hasPendingDctRecovery() const { return false; }

DctRecoveryStatus RdmaDcContext::processPendingDctRecovery(uint64_t) {
    return DctRecoveryStatus::kIdle;
}

void RdmaDcContext::clearPendingDctRecovery() {}

#ifdef WITH_METRICS
RailCounters *RdmaDcContext::railCountersForSlice(
    const Transport::Slice *) const {
    return nullptr;
}
#endif

#endif  // USE_MLX5DV

}  // namespace mooncake
