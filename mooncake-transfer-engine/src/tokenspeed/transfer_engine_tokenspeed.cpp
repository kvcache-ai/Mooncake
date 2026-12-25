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

// TokenSpeed's C entry points (transfer_engine_tokenspeed.h, ABI version 1)
// over the core TransferEngine.
//
// Each entry does what the Python binding's method of the same purpose does
// (mooncake-integration/transfer_engine/transfer_engine_py.cpp: initialize,
// getRpcPort, registerMemory, unregisterMemory, batchTransferSync,
// batchTransferSyncWritePages): the same segment-handle cache, retries and
// timeout. It drives TransferEngine directly rather than through the binding,
// because the binding releases the GIL around every transfer and these
// entries are called from native threads that do not hold it.
//
// Because they go through TransferEngine, the entries use whichever engine the
// build and environment select, including TENT (USE_TENT, MC_USE_TENT=1).
//
// As in the binding, the protocol is passed to TransferEngine::init, and an
// explicit "tcp" skips HCA discovery and installs the TCP transport. Not
// mirrored: the binding's EFA- and CXI-build transport setup, its Python
// buffer allocator, and its opt-in parallel batch submission.
//
// Differences from the binding, per the header's contract:
//   - max_batch_size 0 submits all spans in one batch (the binding rejects 0);
//   - ts_mooncake_read_pages, the READ counterpart of write_pages, which the
//     binding lacks.

#include "transfer_engine_tokenspeed.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <numeric>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include "batch_submit.h"
#include "common.h"
#include "transfer_engine.h"

using mooncake::TransferEngine;
using mooncake::TransferRequest;
using mooncake::TransferStatusEnum;

struct ts_mooncake_engine {
    std::unique_ptr<TransferEngine> engine;
    std::mutex mutex;  // guards handles
    std::unordered_map<std::string, mooncake::SegmentHandle> handles;
    int64_t timeout_ns = 0;
};

namespace {

constexpr int64_t kNanosPerSecond = 1000 * 1000 * 1000;
constexpr mooncake::SegmentHandle kNoSegment = (mooncake::SegmentHandle)-1;

// buildDeviceFilter in the binding.
std::vector<std::string> device_filter(const char *device_names) {
    std::stringstream ss(device_names ? device_names : "");
    std::string item;
    std::vector<std::string> tokens;
    while (std::getline(ss, item, ',')) tokens.push_back(item);
    return tokens;
}

// parseConnectionString followed by buildConnString, as initialize() chains
// them.
std::string connection_string(const char *metadata_server) {
    const std::string conn = metadata_server ? metadata_server : "";
    if (conn == P2PHANDSHAKE) return P2PHANDSHAKE;
    if (conn.find("://") != std::string::npos) return conn;
    return "etcd://" + conn;
}

// evictStaleSegment: drop the cached handle of a peer that no longer answers.
void evict_stale_segment(ts_mooncake_engine *te, const std::string &target,
                         mooncake::SegmentHandle failed) {
    if (te->engine->CheckSegmentStatus(failed).ok()) return;
    std::lock_guard<std::mutex> guard(te->mutex);
    auto it = te->handles.find(target);
    if (it == te->handles.end() || it->second != failed) return;
    LOG(WARNING) << "Evicting stale segment for target " << target;
    te->engine->closeSegment(failed);
    // Null under TENT, which drops its own segment cache in closeSegment().
    if (auto metadata = te->engine->getMetadata())
        metadata->removeSegmentDesc(target);
    te->handles.erase(it);
}

// batchTransferSync: open (and cache) the target segment, then run the batch
// synchronously, retrying up to numContexts() + 1 times within one deadline of
// the transfer timeout plus 1 ns per byte.
int sync_batch(ts_mooncake_engine *te, const char *target,
               const std::vector<uintptr_t> &local,
               const std::vector<uintptr_t> &peer,
               const std::vector<size_t> &lengths, TransferRequest::OpCode op) {
    if (local.empty()) return 0;
    mooncake::SegmentHandle handle;
    {
        std::lock_guard<std::mutex> guard(te->mutex);
        auto it = te->handles.find(target);
        if (it != te->handles.end()) {
            handle = it->second;
        } else {
            handle = te->engine->openSegment(target);
            if (handle == kNoSegment) {
                LOG(ERROR) << "openSegment failed for " << target;
                return -1;
            }
            te->handles[target] = handle;
        }
    }

    using Clock = std::chrono::steady_clock;
    const auto deadline =
        Clock::now() +
        std::chrono::nanoseconds(
            te->timeout_ns +
            std::accumulate(lengths.begin(), lengths.end(), int64_t{0}));
    const auto build_requests = [&](size_t begin, size_t end) {
        std::vector<TransferRequest> requests(end - begin);
        for (size_t i = begin; i < end; ++i) {
            auto &request = requests[i - begin];
            request.opcode = op;
            request.source = reinterpret_cast<void *>(local[i]);
            request.target_id = handle;
            request.target_offset = peer[i];
            request.length = lengths[i];
            request.advise_retry_cnt = 0;
        }
        return requests;
    };

    std::vector<uint8_t> states(local.size());
    const int max_retry = te->engine->numContexts() + 1;
    for (int retry = 0; retry < max_retry; ++retry) {
        if (Clock::now() >= deadline) {
            LOG(ERROR) << "Transfer to " << target
                       << " timed out before attempt " << retry;
            return -1;
        }
        mooncake::BatchTransferInfo info;
        const auto status = te->engine->transferSyncBatch(
            handle, local.size(), build_requests, deadline, states, &info);
        if (status.ok() &&
            info.allCompleted(states, TransferStatusEnum::COMPLETED))
            return 0;
        LOG(ERROR) << "Transfer to " << target
                   << " failed: status=" << status.ToString()
                   << "; stop_reason=" << static_cast<int>(info.stop_reason)
                   << "; all_drained=" << info.all_drained
                   << "; release=" << info.release_error;
        if (info.submit_failed) {
            evict_stale_segment(te, target, handle);
            return -1;
        }
        if (!info.retryable) return -1;
    }
    return -1;
}

// batchTransferSyncWritePages, for both directions. Span (f, i) copies
// row[4] bytes from row[0] + src_pages[i] * row[1] to
// row[2] + dst_pages[i] * row[3], with row = fields + 5 * f; for a WRITE the
// source is local, for a READ it is the peer's. Field-major, in batches of at
// most max_batch_size (0: one batch); returns the first failing batch's
// status. The int64 row values are read back as unsigned addresses.
int sync_pages(ts_mooncake_engine *te, const char *target,
               const int64_t *src_pages, const int64_t *dst_pages,
               size_t num_pages, const int64_t *fields, size_t num_fields,
               size_t max_batch_size, TransferRequest::OpCode op) {
    const size_t total = num_pages * num_fields;
    if (total == 0) return 0;
    const size_t step = max_batch_size == 0 ? total : max_batch_size;
    std::vector<uintptr_t> local, peer;
    std::vector<size_t> lengths;
    for (size_t start = 0; start < total; start += step) {
        const size_t stop = std::min(total, start + step);
        local.clear();
        peer.clear();
        lengths.clear();
        for (size_t d = start; d < stop; ++d) {
            const int64_t *row = fields + (d / num_pages) * 5;
            const size_t i = d % num_pages;
            const auto src =
                static_cast<uintptr_t>(static_cast<uint64_t>(row[0]) +
                                       static_cast<uint64_t>(src_pages[i]) *
                                           static_cast<uint64_t>(row[1]));
            const auto dst =
                static_cast<uintptr_t>(static_cast<uint64_t>(row[2]) +
                                       static_cast<uint64_t>(dst_pages[i]) *
                                           static_cast<uint64_t>(row[3]));
            local.push_back(op == TransferRequest::WRITE ? src : dst);
            peer.push_back(op == TransferRequest::WRITE ? dst : src);
            lengths.push_back(static_cast<size_t>(row[4]));
        }
        const int ret = sync_batch(te, target, local, peer, lengths, op);
        if (ret != 0) return ret;
    }
    return 0;
}

int sync_spans(ts_mooncake_engine *te, const char *target,
               const uint64_t *sources, const uint64_t *destinations,
               const uint64_t *lengths, size_t count,
               TransferRequest::OpCode op) {
    std::vector<uintptr_t> local(count), peer(count);
    std::vector<size_t> len(count);
    for (size_t i = 0; i < count; ++i) {
        // WRITE: local sources to peer destinations; READ: peer sources to
        // local destinations.
        local[i] = op == TransferRequest::WRITE ? sources[i] : destinations[i];
        peer[i] = op == TransferRequest::WRITE ? destinations[i] : sources[i];
        len[i] = lengths[i];
    }
    return sync_batch(te, target, local, peer, len, op);
}

// Runs a transfer for a C caller: an exception (such as std::bad_alloc) becomes
// a failed transfer.
template <typename Transfer>
int no_throw(const char *entry, Transfer &&transfer) {
    try {
        return transfer();
    } catch (const std::exception &e) {
        LOG(ERROR) << entry << ": " << e.what();
        return -1;
    }
}

}  // namespace

extern "C" {

__attribute__((visibility("default"))) int ts_mooncake_abi_version(void) {
    return TS_MOONCAKE_ABI_VERSION;
}

__attribute__((visibility("default"))) ts_mooncake_engine_t *ts_mooncake_create(
    const char *local_hostname, const char *metadata_server,
    const char *protocol, const char *device_name) {
    try {
        const std::string proto = protocol ? protocol : "";
        if (proto == "xgmi") {
            LOG(ERROR) << "Protocol 'xgmi' is not supported; use 'hip'";
            return nullptr;
        }
        auto te = std::make_unique<ts_mooncake_engine>();
        const char *timeout = std::getenv("MC_TRANSFER_TIMEOUT");
        te->timeout_ns =
            (timeout ? std::max(5, std::atoi(timeout)) : 30) * kNanosPerSecond;
        const bool use_flagcx = proto == "flagcx";
        const bool use_tcp = proto == "tcp";
        te->engine = std::make_unique<TransferEngine>(
            !use_flagcx && !use_tcp, device_filter(device_name));
        const std::string conn = connection_string(metadata_server);
        const std::string hostname = local_hostname ? local_hostname : "";
        int ret;
        if (std::getenv("MC_LEGACY_RPC_PORT_BINDING")) {
            auto host_port = mooncake::parseHostNameWithPort(hostname);
            ret = te->engine->init(conn, hostname, host_port.first.c_str(),
                                   host_port.second, proto);
        } else {
            // The last two arguments are unused here, as in the binding.
            ret = te->engine->init(conn, hostname, "", 0, proto);
        }
        if (ret) return nullptr;
        if (use_flagcx && !te->engine->installTransport("flagcx", nullptr)) {
            LOG(ERROR) << "Failed to install FlagCX transport";
            return nullptr;
        }
        if (use_tcp && !te->engine->isUsingTent()) {
            // init() honors MC_FORCE_TCP and, in single-protocol builds,
            // MC_FORCE_SHM. Do not replace an exclusive SHM transport.
            bool needs_tcp = !te->engine->getTransport("tcp");
#ifndef ENABLE_MULTI_PROTOCOL
            if (te->engine->getTransport("shm")) needs_tcp = false;
#endif
            if (needs_tcp && !te->engine->installTransport("tcp", nullptr)) {
                LOG(ERROR) << "Failed to install requested TCP transport";
                return nullptr;
            }
        }
        // Ownership passes to the caller, which releases it with
        // ts_mooncake_destroy.
        return te.release();
    } catch (const std::exception &e) {
        LOG(ERROR) << "ts_mooncake_create: " << e.what();
        return nullptr;
    }
}

__attribute__((visibility("default"))) void ts_mooncake_destroy(
    ts_mooncake_engine_t *te) {
    // The handle was released from a unique_ptr in ts_mooncake_create; the
    // caller hands it back here exactly once.
    std::unique_ptr<ts_mooncake_engine> owned(te);
    if (!owned) return;
    for (auto &handle : owned->handles)
        owned->engine->closeSegment(handle.second);
    owned->handles.clear();
    owned->engine.reset();
}

__attribute__((visibility("default"))) int ts_mooncake_rpc_port(
    ts_mooncake_engine_t *te) {
    return te->engine->getRpcPort();
}

__attribute__((visibility("default"))) int ts_mooncake_register(
    ts_mooncake_engine_t *te, void *addr, size_t length) {
    return te->engine->registerLocalMemory(addr, length,
                                           mooncake::kWildcardLocation);
}

__attribute__((visibility("default"))) int ts_mooncake_unregister(
    ts_mooncake_engine_t *te, void *addr) {
    return te->engine->unregisterLocalMemory(addr);
}

__attribute__((visibility("default"))) int ts_mooncake_write(
    ts_mooncake_engine_t *te, const char *target, const uint64_t *sources,
    const uint64_t *destinations, const uint64_t *lengths, size_t count) {
    return no_throw("ts_mooncake_write", [&] {
        return sync_spans(te, target, sources, destinations, lengths, count,
                          TransferRequest::WRITE);
    });
}

__attribute__((visibility("default"))) int ts_mooncake_write_pages(
    ts_mooncake_engine_t *te, const char *target, const int64_t *src_pages,
    const int64_t *dst_pages, size_t num_pages, const int64_t *fields,
    size_t num_fields, size_t max_batch_size) {
    return no_throw("ts_mooncake_write_pages", [&] {
        return sync_pages(te, target, src_pages, dst_pages, num_pages, fields,
                          num_fields, max_batch_size, TransferRequest::WRITE);
    });
}

__attribute__((visibility("default"))) int ts_mooncake_read(
    ts_mooncake_engine_t *te, const char *target, const uint64_t *sources,
    const uint64_t *destinations, const uint64_t *lengths, size_t count) {
    return no_throw("ts_mooncake_read", [&] {
        return sync_spans(te, target, sources, destinations, lengths, count,
                          TransferRequest::READ);
    });
}

__attribute__((visibility("default"))) int ts_mooncake_read_pages(
    ts_mooncake_engine_t *te, const char *target, const int64_t *src_pages,
    const int64_t *dst_pages, size_t num_pages, const int64_t *fields,
    size_t num_fields, size_t max_batch_size) {
    return no_throw("ts_mooncake_read_pages", [&] {
        return sync_pages(te, target, src_pages, dst_pages, num_pages, fields,
                          num_fields, max_batch_size, TransferRequest::READ);
    });
}

}  // extern "C"
