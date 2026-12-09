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

#include "transport/barex_transport/barex_context.h"

#include <cstdlib>
#include <unordered_set>

#include "transport/barex_transport/barex_planning.h"

namespace mooncake {

using namespace accl::barex;

BarexContext::BarexContext(XContext* xcontext, bool use_cpu, int device_id)
    : xcontext_(xcontext),
      barex_use_cpu_(use_cpu),
      barex_local_device_(device_id) {
    const char *print_log = std::getenv("ACCL_PRINT_LOG");
    if (print_log) {
        int val = atoi(print_log);
        if (val != 0) {
            print_log_ = true;
        }
    }
}

BarexContext::~BarexContext() {
    if (xcontext_) {
        xcontext_->Shutdown();
        xcontext_->WaitStop();
        delete xcontext_;
    }
}

int BarexContext::addChannel(SegmentID sid, int device_id, XChannel* ch) {
    channel_cache_.put(sid, device_id, ch);
    return 0;
}

XChannel* BarexContext::getChannel(SegmentID sid, int device_id, int idx) {
    XChannel* channel = channel_cache_.find(sid, device_id, idx);
    return channel;
}

int BarexContext::getChannelCount(SegmentID sid, int device_id) {
    return channel_cache_.count(sid, device_id);
}

int BarexContext::checkStatus(SegmentID sid) {
    return channel_cache_.RemoveInvalidChannels(sid);
}

XContext* BarexContext::getCtx() { return xcontext_; }

std::vector<XChannel*> BarexContext::getAllChannel() {
    return channel_cache_.copyAll();
}

// Split `total_size` slices into `channel_count` contiguous ranges, spreading
// the remainder over the first ranges so that the sizes differ by at most one.
// See barex::channelRanges in barex_planning.h.
int BarexContext::submitPostSend(
    const std::vector<Transport::Slice*>& slice_list, SegmentID target) {
    int total_size = slice_list.size();
    if (total_size <= 0) {
        LOG(ERROR) << "empty slice size";
        return -1;
    }
    int device_id = index_;
    std::vector<XChannel*> chs;
    bool ret = channel_cache_.find(target, device_id, chs);
    if (!ret || chs.empty()) {
        LOG(ERROR) << "no channel found for target " << target;
        for (auto* slice : slice_list) {
            slice->markFailed();
        }
        return -1;
    }
    int channel_count = chs.size();
    auto ranges = barex::channelRanges(total_size, channel_count);

    // A slice has to be marked failed exactly once, and posting is per opcode
    // partition now: a WriteBatch that went through is still settled by its
    // own callback when the ReadBatch of the same range fails to post. Marking
    // the whole range here would drive the completion counter past
    // slice_count and leave the task unpublished forever.
    std::vector<char> posted(total_size, 0);
    auto fail_unposted = [&](int from) {
        for (int j = from; j < total_size; ++j) {
            if (!posted[j]) slice_list[j]->markFailed();
        }
    };

    size_t block_size = slice_list[0]->length;

    for (size_t i = 0; i < ranges.size(); ++i) {
        auto [start, end] = ranges[i];
        if (start == end) break;
        XChannel* channel = chs[i];
        if (!channel) {
            LOG(ERROR) << "Write fail, target " << target << ", dev "
                       << device_id;
            fail_unposted(start);
            return -1;
        }
        if (!channel->IsActive()) {
            LOG(WARNING) << "Write fail, channel status error " << channel;
            channel_cache_.erase(target, device_id, i);
            fail_unposted(start);
            return -1;
        }
        int peer_nic_id = channel->GetPeerNicId();
        // A batch may legally mix READ and WRITE entries for the same peer and
        // the wire call differs per opcode, so partition the range before
        // posting. Deriving one opcode from slice_list[0] would push READs
        // through WriteBatch and overwrite the peer's source region.
        auto split = barex::splitByOpcode(start, end, [&](int idx) {
            return slice_list[idx]->opcode == Transport::TransferRequest::READ;
        });
        auto build_payload = [&](const std::vector<int>& idxs)
            -> std::shared_ptr<std::vector<rw_memp_t>> {
            auto datas = std::make_shared<std::vector<rw_memp_t>>();
            datas->reserve(idxs.size());
            for (int idx : idxs) {
                Transport::Slice* slice = slice_list[idx];
                // The peer key depends on which NIC the channel landed on, so
                // it can only be resolved here. A missing slot, or the 0 that
                // registerLocalMemoryBase leaves when the peer never exported
                // this buffer on that NIC, is a hard error: Slice::rdma shares
                // a union with the other transports' payloads and is recycled
                // from a process-wide cache, so dest_rkey would be whatever
                // another transport last wrote there, possibly a valid key for
                // a different address. Refusing is the only safe answer.
                const auto *peer_key =
                    barex::peerKeyForNic(slice->dest_rkeys, peer_nic_id);
                if (!peer_key) {
                    LOG(ERROR) << "no peer rkey for nic " << peer_nic_id
                               << " (" << slice->dest_rkeys.size()
                               << " slots), target " << target << ", dev "
                               << device_id;
                    return nullptr;
                }
                accl::barex::rw_memp_t w_m;
                w_m.sg.addr = (uint64_t)slice->source_addr;
                w_m.sg.length = (uint32_t)slice->length;
                w_m.sg.lkey = slice->rdma.source_lkey;
                w_m.data.d_type = barex_use_cpu_ ? CPU : GPU;
                w_m.data.device_id = barex_local_device_;
                w_m.r_addr = slice->rdma.dest_addr;
                w_m.r_key = *peer_key;
                w_m.r_ttl_ms = UINT64_MAX;
                datas->emplace_back(std::move(w_m));
            }
            return datas;
        };

        auto post_batch = [&](bool is_write,
                              const std::vector<int>& idxs) -> int {
            if (idxs.empty()) return 0;
            auto payload = build_payload(idxs);
            if (!payload) {
                // Nothing of this range has been posted yet, so a single
                // markFailed() per slice below settles it exactly once.
                fail_unposted(start);
                return -3;
            }
            auto posted_idxs = std::make_shared<std::vector<int>>(idxs);
            bool print_log = print_log_;
            uint64_t start_time = print_log ? getCurrentTimeUs() : 0;
            auto on_done = [block_size, start_time, posted_idxs, print_log,
                            is_write, slice_list](accl::barex::Status s) {
                if (!s.IsOk()) {
                    LOG(ERROR) << (is_write ? "WriteBatch" : "ReadBatch")
                               << " fail, " << s.ErrMsg().c_str();
                    for (int idx : *posted_idxs) slice_list[idx]->markFailed();
                } else {
                    for (int idx : *posted_idxs)
                        slice_list[idx]->markSuccess();
                }
                if (print_log) {
                    uint64_t cost = getCurrentTimeUs() - start_time;
                    LOG(INFO) << (is_write ? "Write" : "Read") << "Batch "
                              << posted_idxs->size() << " size " << block_size
                              << " cost " << cost << " us";
                }
            };
            BarexResult r =
                is_write ? channel->WriteBatch(payload, on_done, true)
                         : channel->ReadBatch(payload, on_done, true);
            if (r != accl::barex::BAREX_SUCCESS) {
                LOG(ERROR) << (is_write ? "WriteBatch" : "ReadBatch")
                           << " fail, ret " << r;
                fail_unposted(start);
                return -2;
            }
            for (int idx : idxs) posted[idx] = 1;
            return 0;
        };
        int post_ret = post_batch(true, split.write);
        if (post_ret) return post_ret;
        post_ret = post_batch(false, split.read);
        if (post_ret) return post_ret;
    }
    return 0;
}

int BarexContext::submitPostSend(
    const std::vector<Transport::Slice*>& slice_list) {
    std::unordered_set<Transport::Slice*> submitted_slices;
    auto mark_unsubmitted_failed = [&]() {
        for (auto* slice : slice_list) {
            if (submitted_slices.count(slice) == 0) {
                slice->markFailed();
            }
        }
    };

    std::unordered_map<
        SegmentID, std::unordered_map<int, std::vector<accl::barex::rw_memp_t>>>
        sid_dev_data_map;
    std::unordered_map<SegmentID,
                       std::unordered_map<int, std::vector<Transport::Slice*>>>
        sid_dev_slice_map;
    for (auto slice : slice_list) {
        accl::barex::rw_memp_t w_m;
        w_m.sg.addr = (uint64_t)slice->source_addr;
        w_m.sg.length = (uint32_t)slice->length;
        w_m.sg.lkey = slice->rdma.source_lkey;
        w_m.data.d_type = barex_use_cpu_ ? CPU : GPU;
        w_m.data.device_id = barex_local_device_;
        w_m.r_addr = slice->rdma.dest_addr;
        // Filled in per channel below, once the peer NIC is known. Never read
        // Slice::rdma.dest_rkey here: barex does not assign it, and the field
        // is a union shared with the other transports in a recycled slice.
        w_m.r_key = 0;
        w_m.r_ttl_ms = UINT64_MAX;
        auto& dev_map = sid_dev_data_map[slice->target_id];
        int lkey_index = slice->rdma.lkey_index;
        dev_map[lkey_index].push_back(w_m);
        auto& slice_map = sid_dev_slice_map[slice->target_id];
        slice_map[lkey_index].push_back(slice);
    }
    for (auto& pair : sid_dev_data_map) {
        SegmentID sid = pair.first;
        auto& dev_map = pair.second;

        for (auto& dev_pair : dev_map) {
            int dev = dev_pair.first;
            std::vector<accl::barex::rw_memp_t>& data_vec = dev_pair.second;
            std::vector<Transport::Slice*>& slice_vec =
                sid_dev_slice_map[sid][dev];
            size_t data_size = data_vec.size();
            int qp_in_use = qp_num_per_ctx_;
            if (data_size < (size_t)qp_num_per_ctx_) {
                qp_in_use = data_size;
            }
            size_t begin_idx = 0;
            size_t end_idx = 0;
            size_t batch_size = data_size / qp_in_use;
            size_t reminder = data_size % qp_in_use;

            int retry_cnt = 5;
            for (int i = 0; i < qp_in_use; i++) {
                XChannel* channel = nullptr;
                for (int j = 0; j < retry_cnt; j++) {
                    channel = channel_cache_.find(sid, dev, i);
                    if (!channel) {
                        LOG(ERROR)
                            << "Write fail, sid " << sid << ", dev " << dev
                            << ", id " << i << " not found, retry " << j << "/"
                            << retry_cnt;
                        break;
                    }
                    if (!channel->IsActive()) {
                        LOG(WARNING)
                            << "Write fail, channel status error " << channel
                            << " retry " << j << "/" << retry_cnt;
                        channel_cache_.erase(sid, dev, i);
                        continue;
                    }
                }
                if (!channel) {
                    LOG(ERROR) << "Write fail, no channel found";
                    mark_unsubmitted_failed();
                    return -1;
                }

                end_idx += batch_size;
                if (i == qp_in_use - 1) {
                    end_idx += reminder;
                }
                int peer_nic_id = channel->GetPeerNicId();
                auto data_chunk_read =
                    std::make_shared<std::vector<accl::barex::rw_memp_t>>();
                auto data_chunk_write =
                    std::make_shared<std::vector<accl::barex::rw_memp_t>>();
                auto slice_chunk_read =
                    std::make_shared<std::vector<Transport::Slice*>>();
                auto slice_chunk_write =
                    std::make_shared<std::vector<Transport::Slice*>>();
                for (size_t idx = begin_idx; idx < end_idx; idx++) {
                    Transport::Slice* slice = slice_vec[idx];
                    const auto *peer_key =
                        barex::peerKeyForNic(slice->dest_rkeys, peer_nic_id);
                    if (!peer_key) {
                        LOG(ERROR) << "no peer rkey for nic " << peer_nic_id
                                   << ", sid " << sid << ", dev " << dev;
                        mark_unsubmitted_failed();
                        return -3;
                    }
                    data_vec[idx].r_key = *peer_key;
                    if (slice->opcode == Transport::TransferRequest::READ) {
                        data_chunk_read->emplace_back(data_vec[idx]);
                        slice_chunk_read->emplace_back(slice);
                    } else {
                        data_chunk_write->emplace_back(data_vec[idx]);
                        slice_chunk_write->emplace_back(slice);
                    }
                }

                if (!data_chunk_write->empty()) {
                    BarexResult r = channel->WriteBatch(
                        data_chunk_write,
                        [slice_chunk_write](accl::barex::Status s) {
                            if (!s.IsOk()) {
                                LOG(ERROR) << "WriteBatch fail, "
                                           << s.ErrMsg().c_str();
                                for (auto slice : *slice_chunk_write) {
                                    slice->markFailed();
                                }
                            } else {
                                for (auto slice : *slice_chunk_write) {
                                    slice->markSuccess();
                                }
                            }
                        },
                        true);
                    if (r != accl::barex::BAREX_SUCCESS) {
                        LOG(ERROR) << "WriteBatch fail, ret " << r;
                        mark_unsubmitted_failed();
                        return -2;
                    }
                    submitted_slices.insert(slice_chunk_write->begin(),
                                            slice_chunk_write->end());
                }
                if (!data_chunk_read->empty()) {
                    BarexResult r = channel->ReadBatch(
                        data_chunk_read,
                        [slice_chunk_read](accl::barex::Status s) {
                            if (!s.IsOk()) {
                                LOG(ERROR)
                                    << "ReadBatch fail, " << s.ErrMsg().c_str();
                                for (auto slice : *slice_chunk_read) {
                                    slice->markFailed();
                                }
                            } else {
                                for (auto slice : *slice_chunk_read) {
                                    slice->markSuccess();
                                }
                            }
                        },
                        true);
                    if (r != accl::barex::BAREX_SUCCESS) {
                        LOG(ERROR) << "ReadBatch fail, ret " << r;
                        mark_unsubmitted_failed();
                        return -2;
                    }
                    submitted_slices.insert(slice_chunk_read->begin(),
                                            slice_chunk_read->end());
                }
                begin_idx += batch_size;
            }
        }
    }
    return 0;
}

}  // namespace mooncake