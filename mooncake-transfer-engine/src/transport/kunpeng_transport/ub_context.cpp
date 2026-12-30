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

#include <glog/logging.h>
#include <atomic>
#include <memory>
#include <utility>
#include <cassert>
#include <sys/epoll.h>
#include <asio/post.hpp>
#include "config.h"
#include "transport/kunpeng_transport/ub_context.h"
#include "transport/kunpeng_transport/ub_endpoint.h"

namespace mooncake {
std::shared_ptr<UbEndPoint> UbSIEVEEndpointStore::getEndpoint(
    const std::string& peer_nic_path) {
    RWSpinlock::ReadGuard guard(endpoint_map_lock_);
    auto iter = endpoint_map_.find(peer_nic_path);
    if (iter != endpoint_map_.end()) {
        iter->second.second.store(
            true, std::memory_order_relaxed);  // This is safe within read lock
        // because of idempotence
        return iter->second.first;
    }
    return nullptr;
}

std::shared_ptr<UbEndPoint> UbSIEVEEndpointStore::insertEndpoint(
    const std::string& peer_nic_path, UbContext* context) {
    RWSpinlock::WriteGuard guard(endpoint_map_lock_);
    if (endpoint_map_.find(peer_nic_path) != endpoint_map_.end()) {
        LOG(INFO) << "Endpoint " << peer_nic_path
                  << " already exists in SIEVEEndpointStore";
        return endpoint_map_[peer_nic_path].first;
    }
    auto endpoint = context->makeEndpoint();
    if (!endpoint) {
        LOG(ERROR) << "Failed to allocate memory for UbEndPoint";
        return nullptr;
    }
    auto& config = globalConfig();
    int ret = endpoint->construct(config);
    if (ret) return nullptr;

    while (this->getSize() >= max_size_) evictEndpoint();

    endpoint->setPeerNicPath(peer_nic_path);
    endpoint_map_[peer_nic_path] = std::make_pair(endpoint, false);
    fifo_list_.push_front(peer_nic_path);
    fifo_map_[peer_nic_path] = fifo_list_.begin();
    return endpoint;
}

int UbSIEVEEndpointStore::deleteEndpoint(const std::string& peer_nic_path) {
    RWSpinlock::WriteGuard guard(endpoint_map_lock_);
    auto iter = endpoint_map_.find(peer_nic_path);
    if (iter != endpoint_map_.end()) {
        waiting_list_len_++;
        waiting_list_.insert(iter->second.first);
        endpoint_map_.erase(iter);
        auto fifo_iter = fifo_map_[peer_nic_path];
        if (hand_.has_value() && hand_.value() == fifo_iter) {
            fifo_iter == fifo_list_.begin() ? hand_ = std::nullopt
                                            : hand_ = std::prev(fifo_iter);
        }
        fifo_list_.erase(fifo_iter);
        fifo_map_.erase(peer_nic_path);
    }
    return 0;
}

int UbSIEVEEndpointStore::deleteEndpointByPtr(UbEndPoint* point_ptr) {
    RWSpinlock::WriteGuard guard(endpoint_map_lock_);
    for (auto iter = endpoint_map_.begin(); iter != endpoint_map_.end();
         iter++) {
        if (iter->second.first.get() == point_ptr) {
            std::string peer_nic_path = iter->first;
            iter->second.first->deconstruct();
            waiting_list_len_++;
            waiting_list_.insert(iter->second.first);
            auto fifo_iter = fifo_map_[peer_nic_path];
            if (hand_.has_value() && hand_.value() == fifo_iter) {
                fifo_iter == fifo_list_.begin() ? hand_ = std::nullopt
                                                : hand_ = std::prev(fifo_iter);
            }
            fifo_list_.erase(fifo_iter);
            fifo_map_.erase(peer_nic_path);
            endpoint_map_.erase(iter);
            return 0;
        }
    }
    return 0;
}

void UbSIEVEEndpointStore::evictEndpoint() {
    if (fifo_list_.empty()) {
        return;
    }
    auto o = hand_.has_value() ? hand_.value() : --fifo_list_.end();
    std::string victim;
    while (true) {
        victim = *o;
        if (endpoint_map_[victim].second.load(std::memory_order_relaxed)) {
            endpoint_map_[victim].second.store(false,
                                               std::memory_order_relaxed);
            o = (o == fifo_list_.begin() ? --fifo_list_.end() : std::prev(o));
        } else {
            break;
        }
    }
    hand_ = (o == fifo_list_.begin() ? --fifo_list_.end() : std::prev(o));
    fifo_list_.erase(o);
    fifo_map_.erase(victim);
    auto victim_instance = endpoint_map_[victim].first;
    victim_instance->set_active(false);
    waiting_list_len_++;
    waiting_list_.insert(victim_instance);
    endpoint_map_.erase(victim);
    return;
}

void UbSIEVEEndpointStore::reclaimEndpoint() {
    if (waiting_list_len_.load(std::memory_order_relaxed) == 0) return;
    RWSpinlock::WriteGuard guard(endpoint_map_lock_);
    std::vector<std::shared_ptr<UbEndPoint>> to_delete;
    for (auto& endpoint : waiting_list_)
        if (!endpoint->hasOutstandingSlice()) to_delete.push_back(endpoint);
    for (auto& endpoint : to_delete) waiting_list_.erase(endpoint);
    waiting_list_len_ -= to_delete.size();
}

int UbSIEVEEndpointStore::destroy() {
    for (auto& endpoint : waiting_list_) endpoint->deconstruct();
    for (auto& kv : endpoint_map_) kv.second.first->deconstruct();
    return 0;
}

int UbSIEVEEndpointStore::disconnect() {
    for (auto& endpoint : waiting_list_) endpoint->disconnect();
    for (auto& kv : endpoint_map_) kv.second.first->disconnect();
    return 0;
}

size_t UbSIEVEEndpointStore::getSize() { return endpoint_map_.size(); }

const static int kTransferWorkerCount = globalConfig().workers_per_ctx;

UbWorkerPool::UbWorkerPool(UbContext& context, int numa_socket_id)
    : context_(context),
      numa_socket_id_(numa_socket_id),
      workers_running_(true),
      suspended_flag_(0),
      redispatch_counter_(0),
      submitted_slice_count_(0),
      processed_slice_count_(0) {
    for (auto& i : slice_queue_count_) i.store(0, std::memory_order_relaxed);
    pending_refresh_.resize(kTransferWorkerCount);
    collective_slice_queue_.resize(kTransferWorkerCount);
    for (int i = 0; i < kTransferWorkerCount; ++i) {
        worker_thread_.emplace_back([this, i] { transferWorker(i); });
    }
    worker_thread_.emplace_back([this] { monitorWorker(); });
}

UbWorkerPool::~UbWorkerPool() {
    if (workers_running_) {
        workers_running_.store(false);
        cond_var_.notify_all();
        for (auto& entry : worker_thread_) entry.join();
    }
    // RPCs may still hold an endpoint referencing this context.
    handshake_pool_.stop();
    metadata_refresh_pool_.stop();
    handshake_pool_.join();
    metadata_refresh_pool_.join();
    for (auto& worker : pending_refresh_)
        for (auto& entry : worker)
            for (auto* slice : entry.second.slices) slice->markFailed();
    for (auto& worker : collective_slice_queue_)
        for (auto& entry : worker)
            for (auto* slice : entry.second) slice->markFailed();
    for (auto& shard : slice_queue_)
        for (auto& entry : shard)
            for (auto* slice : entry.second) slice->markFailed();
}

int UbWorkerPool::submitPostSend(
    const std::vector<Transport::Slice*>& slice_list) {
#ifdef CONFIG_CACHE_SEGMENT_DESC
    thread_local uint64_t tl_last_cache_ts = getCurrentTimeInNano();
    thread_local std::unordered_map<SegmentID,
                                    std::shared_ptr<UbTransport::SegmentDesc>>
        segment_desc_map;
    uint64_t current_ts = getCurrentTimeInNano();

    if (current_ts - tl_last_cache_ts > 1000000000) {
        segment_desc_map.clear();
        tl_last_cache_ts = current_ts;
    }

    for (auto& slice : slice_list) {
        auto target_id = slice->target_id;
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
    std::unordered_map<UbTransport::SegmentID,
                       std::shared_ptr<UbTransport::SegmentDesc>>
        segment_desc_map;
    for (auto& slice : slice_list) {
        auto target_id = slice->target_id;
        if (!segment_desc_map.count(target_id))
            segment_desc_map[target_id] =
                context_.engine().meta()->getSegmentDescByID(target_id);
    }
#endif  // CONFIG_CACHE_SEGMENT_DESC
    SliceList slice_list_map[kShardCount];
    uint64_t submitted_slice_count = 0;
    thread_local std::unordered_map<int, uint64_t> failed_target_ids;
    for (auto& slice : slice_list) {
        if (failed_target_ids.count(slice->target_id)) {
            auto ts = failed_target_ids[slice->target_id];
            if (getCurrentTimeInNano() - ts < 100000000ull) {
                slice->markFailed();
                continue;
            } else {
                failed_target_ids.erase(slice->target_id);
            }
        }
        auto& peer_segment_desc = segment_desc_map[slice->target_id];
        int buffer_id, device_id;
        auto hint = globalConfig().enable_dest_device_affinity
                        ? context_.deviceName()
                        : "";
        if (UbTransport::selectDevice(peer_segment_desc.get(),
                                      slice->ub.dest_addr, slice->length, hint,
                                      buffer_id, device_id)) {
            peer_segment_desc = context_.engine().meta()->getSegmentDescByID(
                slice->target_id, true);
            if (!peer_segment_desc) {
                LOG(ERROR) << "Cannot reload target segment #"
                           << slice->target_id;
                slice->markFailed();
                failed_target_ids[slice->target_id] = getCurrentTimeInNano();
                continue;
            }

            if (UbTransport::selectDevice(peer_segment_desc.get(),
                                          slice->ub.dest_addr, slice->length,
                                          hint, buffer_id, device_id)) {
                slice->markFailed();
                failed_target_ids[slice->target_id] = getCurrentTimeInNano();
                // The per-device list used to be logged here per event,
                // which floods under failure storms; the throttled
                // fixed-size record inside dumpMetadataContent covers it.
                context_.engine().meta()->dumpMetadataContent(
                    peer_segment_desc, slice->ub.dest_addr, slice->length);
                continue;
            }
        }
        if (!peer_segment_desc) {
            slice->markFailed();
            continue;
        }
        auto targetSegment =
            peer_segment_desc->buffers[buffer_id].tseg[device_id];
        slice->ub.r_seg = context_.retrieveRemoteSeg(targetSegment);
        if (!slice->ub.r_seg) {
            LOG(ERROR) << "[UB] retrieveRemoteSeg failed for target_id="
                       << slice->target_id << " buffer_id=" << buffer_id
                       << " device_id" << device_id
                       << " dest_addr=" << slice->ub.dest_addr;
        }
        auto peer_nic_path =
            MakeNicPath(peer_segment_desc->nicPathServerName(),
                        peer_segment_desc->devices[device_id].name);
        slice->peer_nic_path = peer_nic_path;
        int shard_id = (slice->target_id * 10007 + device_id) % kShardCount;
        slice_list_map[shard_id].push_back(slice);
        submitted_slice_count++;
    }
    for (int shard_id = 0; shard_id < kShardCount; ++shard_id) {
        if (slice_list_map[shard_id].empty()) continue;
        slice_queue_lock_[shard_id].lock();
        for (auto& slice : slice_list_map[shard_id])
            slice_queue_[shard_id][slice->peer_nic_path].push_back(slice);
        slice_queue_count_[shard_id].fetch_add(slice_list_map[shard_id].size(),
                                               std::memory_order_relaxed);
        slice_queue_lock_[shard_id].unlock();
    }
    submitted_slice_count_.fetch_add(submitted_slice_count,
                                     std::memory_order_relaxed);
    if (suspended_flag_.load(std::memory_order_relaxed)) cond_var_.notify_all();
    return 0;
}

void UbWorkerPool::performPostSend(int thread_id) {
    auto& local_slice_queue = collective_slice_queue_[thread_id];
    for (int shard_id = thread_id; shard_id < kShardCount;
         shard_id += kTransferWorkerCount) {
        if (slice_queue_count_[shard_id].load(std::memory_order_relaxed) == 0)
            continue;

        slice_queue_lock_[shard_id].lock();
        for (auto& entry : slice_queue_[shard_id]) {
            for (auto& slice : entry.second)
                local_slice_queue[entry.first].push_back(slice);
            entry.second.clear();
        }
        slice_queue_count_[shard_id].store(0, std::memory_order_relaxed);
        slice_queue_lock_[shard_id].unlock();
    }

    // Redispatch slices to other endpoints, for temporary failures
    thread_local int tl_redispatch_counter = 0;
    if (tl_redispatch_counter <
        redispatch_counter_.load(std::memory_order_relaxed)) {
        tl_redispatch_counter =
            redispatch_counter_.load(std::memory_order_relaxed);
        auto local_slice_queue_clone = local_slice_queue;
        local_slice_queue.clear();
        for (auto& entry : local_slice_queue_clone)
            redispatch(entry.second, thread_id);
        return;
    }

#ifdef CONFIG_CACHE_ENDPOINT
    thread_local uint64_t tl_last_cache_ts = getCurrentTimeInNano();
    thread_local std::unordered_map<std::string, std::shared_ptr<UbEndPoint>>
        endpoint_map;
    uint64_t current_ts = getCurrentTimeInNano();
    if (current_ts - tl_last_cache_ts > 1000000000) {
        endpoint_map.clear();
        tl_last_cache_ts = current_ts;
    }
#endif

    SliceList failed_slice_list;
    for (auto& entry : local_slice_queue) {
        if (entry.second.empty()) continue;

#ifdef USE_FAKE_POST_SEND
        for (auto& slice : entry.second) slice->markSuccess();
        processed_slice_count_.fetch_add(entry.second.size());
        entry.second.clear();
#else
#ifdef CONFIG_CACHE_ENDPOINT
        auto& endpoint = endpoint_map[entry.first];
        if (endpoint == nullptr || !endpoint->active())
            endpoint = context_.endpoint(entry.first);
#else
        auto endpoint = context_.endpoint(entry.first);
#endif
        if (!endpoint) {
            for (auto& slice : entry.second) failed_slice_list.push_back(slice);
            entry.second.clear();
            continue;
        }
        if (!endpoint->active()) {
            if (endpoint->inactiveTime() > 1.0)
                context_.deleteEndpointByPtr(endpoint.get());
            // enable for re-establishation
            for (auto& slice : entry.second) failed_slice_list.push_back(slice);
            entry.second.clear();
            continue;
        }
        if (!endpoint->connected()) {
            if (auto generation = endpoint->tryBeginActiveSetup()) {
                asio::post(handshake_pool_, [endpoint, gen = *generation,
                                             peer = entry.first] {
                    int rc = ERR_ENDPOINT;
                    try {
                        rc = endpoint->setupConnectionsByActive();
                    } catch (const std::exception& e) {
                        LOG(ERROR)
                            << "UB active handshake failed: " << e.what();
                    }
                    if (rc != 0) {
                        LOG(ERROR) << "UB active handshake failed for " << peer
                                   << ", rc=" << rc;
                    }
                    endpoint->finishActiveSetup(gen, rc);
                });
            }
            continue;
        }
        // Set endpoint pointer for each slice before submitting
        for (auto& slice : entry.second) {
            slice->ub.endpoint = endpoint.get();
        }
        endpoint->submitPostSend(entry.second, failed_slice_list);
#endif
    }

    if (!failed_slice_list.empty()) {
        for (auto& slice : failed_slice_list) slice->ub.retry_cnt++;
        redispatch(failed_slice_list, thread_id);
    }
}

void UbWorkerPool::performPoll(int thread_id) {
    int processed_slice_count = 0;
    const static size_t kPollCount = 64;
    // context_.poll() aggregates each completion's jetty_depth here and
    // calls markSuccess() on successful slices in place. Successful slices
    // are NOT returned from poll(), so this worker never dereferences them
    // after they may have been recycled by the submitting thread.
    std::unordered_map<volatile int*, int> jetty_depth_set;
    std::vector<UbTransport::Slice*> failed_slices;
    for (int jfc_index = thread_id; jfc_index < context_.jfcCount();
         jfc_index += kTransferWorkerCount) {
        UbTransport::Slice* failed[kPollCount];
        int num_failed = 0;
        int nr_poll = context_.poll(kPollCount, failed, num_failed,
                                    jetty_depth_set, jfc_index);
        if (nr_poll < 0) {
            LOG(ERROR) << "Worker: Failed to poll jetty for complete";
            continue;
        }
        int num_success = nr_poll - num_failed;
        success_nr_polls += num_success;
        processed_slice_count += num_success;
        for (int i = 0; i < num_failed; ++i) {
            UbTransport::Slice* slice = failed[i];
            assert(slice);
            failed_nr_polls++;
            if (context_.active() && failed_nr_polls > 32 &&
                !success_nr_polls) {
                LOG(WARNING) << "Too many errors found on local UB device "
                             << context_.nicPath() << ", mark it inactive";
                context_.set_active(false);
            }
            slice->ub.retry_cnt++;
            if (slice->ub.retry_cnt >= slice->ub.max_retry_cnt) {
                failed_slices.push_back(slice);
            } else {
                collective_slice_queue_[thread_id][slice->peer_nic_path]
                    .push_back(slice);
                redispatch_counter_++;
            }
        }
        if (nr_poll)
            __sync_fetch_and_sub(context_.outstandingCount(jfc_index), nr_poll);
    }

    for (auto& entry : jetty_depth_set)
        __sync_fetch_and_sub(entry.first, entry.second);

    // Slices that hit max_retry: final markFailed() after all reads (and the
    // jetty depth returns above) are done. Failed slices were never published
    // by poll(), so they remained safe to deref up to this point.
    for (auto& slice : failed_slices) {
        if (slice->ub.endpoint) {
            auto ptr = static_cast<UbEndPoint*>(slice->ub.endpoint);
            context_.deleteEndpointByPtr(ptr);
        }
        slice->markFailed();
        processed_slice_count_++;
    }

    if (processed_slice_count)
        processed_slice_count_.fetch_add(processed_slice_count);
}

void UbWorkerPool::redispatch(std::vector<Transport::Slice*>& slice_list,
                              int thread_id) {
    auto& pending = pending_refresh_[thread_id];
    for (auto* slice : slice_list) {
        if (slice->ub.retry_cnt >= slice->ub.max_retry_cnt) {
            slice->markFailed();
            ++processed_slice_count_;
            continue;
        }
        const auto target = slice->target_id;
        auto& refresh = pending[target];
        if (!refresh.result.valid()) {
            std::packaged_task<std::shared_ptr<Transport::SegmentDesc>()> task(
                [meta = context_.engine().meta(), target] {
                    return meta->getSegmentDescByID(target, true);
                });
            refresh.result = task.get_future();
            asio::post(metadata_refresh_pool_, std::move(task));
        }
        refresh.slices.push_back(slice);
    }
}

void UbWorkerPool::finishRedispatch(int thread_id) {
    auto& pending = pending_refresh_[thread_id];
    for (auto it = pending.begin(); it != pending.end();) {
        auto& refresh = it->second;
        if (refresh.result.wait_for(std::chrono::seconds(0)) !=
            std::future_status::ready) {
            ++it;
            continue;
        }
        std::shared_ptr<Transport::SegmentDesc> peer_segment_desc;
        try {
            peer_segment_desc = refresh.result.get();
        } catch (const std::exception& e) {
            LOG(ERROR) << "UB metadata refresh failed: " << e.what();
        }
        for (auto* slice : refresh.slices) {
            int buffer_id, device_id;
            if (!peer_segment_desc ||
                UbTransport::selectDevice(
                    peer_segment_desc.get(), slice->ub.dest_addr, slice->length,
                    buffer_id, device_id, slice->ub.retry_cnt)) {
                slice->markFailed();
                processed_slice_count_++;
                continue;
            }
            auto targetSegment =
                peer_segment_desc->buffers[buffer_id].tseg[device_id];
            slice->ub.r_seg = context_.retrieveRemoteSeg(targetSegment);
            auto peer_nic_path =
                MakeNicPath(peer_segment_desc->nicPathServerName(),
                            peer_segment_desc->devices[device_id].name);
            slice->peer_nic_path = peer_nic_path;
            collective_slice_queue_[thread_id][peer_nic_path].push_back(slice);
        }
        it = pending.erase(it);
    }
}

void UbWorkerPool::transferWorker(int thread_id) {
    thread_local struct {
        uint64_t post_send_count = 0;
        uint64_t post_send_total_ns = 0;
        std::array<uint64_t, 6> post_send_buckets{};

        uint64_t poll_jfc_count = 0;
        uint64_t poll_jfc_total_ns = 0;
        std::array<uint64_t, 6> poll_jfc_buckets{};
    } stats;
    bindToSocket(numa_socket_id_);
    const static uint64_t kWaitPeriodInNano = 100000000;  // 100ms
    uint64_t last_wait_ts = getCurrentTimeInNano();
    while (workers_running_.load(std::memory_order_relaxed)) {
        auto processed_slice_count =
            processed_slice_count_.load(std::memory_order_relaxed);
        auto submitted_slice_count =
            submitted_slice_count_.load(std::memory_order_relaxed);
        if (processed_slice_count == submitted_slice_count) {
            uint64_t curr_wait_ts = getCurrentTimeInNano();
            if (curr_wait_ts - last_wait_ts > kWaitPeriodInNano) {
                std::unique_lock<std::mutex> lock(cond_mutex_);
                suspended_flag_.fetch_add(1);
                cond_var_.wait_for(lock, std::chrono::seconds(1));
                suspended_flag_.fetch_sub(1);
                last_wait_ts = curr_wait_ts;
            }
            continue;
        }
        finishRedispatch(thread_id);
        performPostSend(thread_id);
#ifndef USE_FAKE_POST_SEND
        performPoll(thread_id);
#endif
    }
}

void UbWorkerPool::monitorWorker() {
    bindToSocket(numa_socket_id_);
    auto last_reset_ts = getCurrentTimeInNano();
    while (workers_running_) {
        auto current_ts = getCurrentTimeInNano();
        if (current_ts - last_reset_ts > 1000000000ll) {
            context_.set_active(true);
            last_reset_ts = current_ts;
        }
        struct epoll_event event{};
        int num_events = epoll_wait(context_.eventFd(), &event, 1, 100);
        if (num_events < 0) {
            if (errno != EWOULDBLOCK && errno != EINTR)
                PLOG(ERROR) << "Worker: epoll_wait()";
            continue;
        }

        if (num_events == 0) continue;

        if (!(event.events & EPOLLIN)) continue;

        if (event.data.fd == context_.getAsyncFd()) doProcessContextEvents();
    }
}

int UbWorkerPool::doProcessContextEvents() {
    return context_.doProcessContextEvents();
}
}  // namespace mooncake
