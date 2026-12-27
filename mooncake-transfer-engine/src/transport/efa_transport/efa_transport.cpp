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

#include "transport/efa_transport/efa_transport.h"

#include <glog/logging.h>
#include <sys/mman.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <future>
#include <set>
#include <thread>

#include <dlfcn.h>
#include <infiniband/verbs.h>

#include "common.h"
#include "config.h"
#include "memory_location.h"
#include "transport/efa_transport/efa_discovery.h"
#include "transport/efa_transport/efa_neuron.h"
#include "topology.h"
#include "transport/batch_registration.h"
#include "transport/efa_transport/efa_context.h"
#include "transport/efa_transport/efa_endpoint.h"

namespace mooncake {

// Default PTE (page table entry) limit per EFA NIC.  EFA hardware supports
// roughly 24 million PTEs per NIC, but we use 22M as a conservative default.
// With 4KB pages: 22M × 4KB ≈ 88GB per NIC.
// With 2MB hugepages: 22M × 2MB ≈ 44TB per NIC (effectively unlimited).
static constexpr size_t kDefaultMaxPteEntries = 22ULL * 1024 * 1024;  // 22M

static size_t getMaxPteEntries() { return kDefaultMaxPteEntries; }

static constexpr size_t kThpPageSize = 2ULL * 1024 * 1024;

EfaTransport::EfaTransport() {
    LOG(INFO) << "[EFA] AWS Elastic Fabric Adapter transport initialized";
}

EfaTransport::~EfaTransport() {
    stopWorkerThreads();
    metadata_->removeSegmentDesc(local_server_name_);
    batch_desc_set_.clear();
    context_list_.clear();
}

void EfaTransport::startWorkerThreads() {
    if (worker_running_) return;

    worker_running_ = true;
    // MC_EFA_CQ_THREADS caps CQ poller count (default 1). Set 0 to disable cap.
    size_t num_threads = context_list_.size();
    const int cq_cap = globalConfig().efa_cq_threads;
    if (cq_cap > 0 && static_cast<size_t>(cq_cap) < num_threads) {
        num_threads = static_cast<size_t>(cq_cap);
    }
    for (size_t i = 0; i < num_threads; i++) {
        worker_threads_.emplace_back(&EfaTransport::workerThreadFunc, this, i);
    }
    LOG(INFO) << "EfaTransport: Started " << num_threads
              << " CQ polling worker threads";
}

void EfaTransport::stopWorkerThreads() {
    if (!worker_running_) return;

    worker_running_ = false;
    for (auto& thread : worker_threads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    worker_threads_.clear();
    LOG(INFO) << "EfaTransport: Stopped CQ polling worker threads";
}

void EfaTransport::workerThreadFunc(int thread_id) {
    const int kPollBatchSize = 64;

    while (worker_running_) {
        bool did_work = false;

        // Poll CQs from all contexts
        for (size_t ctx_idx = thread_id; ctx_idx < context_list_.size();
             ctx_idx += worker_threads_.size()) {
            auto& context = context_list_[ctx_idx];
            if (!context || !context->active()) continue;

            for (size_t cq_idx = 0; cq_idx < context->cqCount(); cq_idx++) {
                int completed = context->pollCq(kPollBatchSize, cq_idx);
                if (completed > 0) {
                    did_work = true;
                }
            }
        }

        // Under the shared-endpoint model there is no per-peer QP to evict:
        // a new peer costs one AV entry (~bytes), not an fi_endpoint slot.
        // Stale peers are reclaimed when submitPostSend() drops a peer whose
        // handshake failed.

        // If no work was done, yield CPU briefly
        if (!did_work) {
            std::this_thread::yield();
        }
    }
}

int EfaTransport::install(std::string& local_server_name,
                          std::shared_ptr<TransferMetadata> meta,
                          std::shared_ptr<Topology> topo) {
    if (topo == nullptr) {
        LOG(ERROR) << "EfaTransport: missing topology";
        return ERR_INVALID_ARGUMENT;
    }

    metadata_ = meta;
    local_server_name_ = local_server_name;
    local_topology_ = topo;

    std::string fabric_error;
    if (!loadLibfabric(&fabric_error)) {
        LOG(ERROR) << "EfaTransport: " << fabric_error;
        return ERR_CONTEXT;
    }

    auto ret = initializeEfaResources();
    if (ret) {
        LOG(ERROR) << "EfaTransport: cannot initialize EFA resources";
        return ret;
    }

    ret = allocateLocalSegmentID();
    if (ret) {
        LOG(ERROR) << "Transfer engine cannot be initialized: cannot "
                      "allocate local segment";
        return ret;
    }

    ret = startHandshakeDaemon(local_server_name);
    if (ret) {
        LOG(ERROR) << "EfaTransport: cannot start handshake daemon";
        return ret;
    }

    ret = metadata_->updateLocalSegmentDesc();
    if (ret) {
        LOG(ERROR) << "EfaTransport: cannot publish segments";
        return ret;
    }

    // Start CQ polling worker threads
    startWorkerThreads();

    return 0;
}

int EfaTransport::preTouchMemory(void* addr, size_t length) {
    if (context_list_.size() == 0) {
        return 0;
    }

    auto hwc = std::thread::hardware_concurrency();
    auto num_threads = hwc > 64 ? 16 : std::min(hwc, 8u);
    size_t block_size = length / num_threads;
    if (block_size == 0) {
        return 0;
    }

    std::vector<std::thread> threads;
    threads.reserve(num_threads);
    std::vector<int> thread_results(num_threads, 0);

    for (size_t thread_i = 0; thread_i < num_threads; ++thread_i) {
        void* block_addr = static_cast<char*>(addr) + thread_i * block_size;
        // The last thread also takes the remainder.
        size_t block_len = thread_i + 1 == num_threads
                               ? length - thread_i * block_size
                               : block_size;
        threads.emplace_back([this, thread_i, block_addr, block_len,
                              &thread_results]() {
            int ret = context_list_[0]->preTouchMemory(block_addr, block_len);
            thread_results[thread_i] = ret;
        });
    }

    for (auto& thread : threads) {
        thread.join();
    }

    for (size_t i = 0; i < num_threads; ++i) {
        if (thread_results[i] != 0) {
            return thread_results[i];
        }
    }

    return 0;
}

int EfaTransport::registerLocalMemory(void* addr, size_t length,
                                      const std::string& name,
                                      bool remote_accessible,
                                      bool update_metadata) {
    return registerLocalMemoryInternal(addr, length, name, remote_accessible,
                                       update_metadata, false);
}

int EfaTransport::registerLocalMemoryInternal(
    void* addr, size_t length, const std::string& name, bool remote_accessible,
    bool update_metadata, bool force_sequential, ThpPlan thp_plan) {
    // Like RdmaTransport: a buffer that is not remote-accessible gets an MR
    // without remote rights and publishes no rkey, so peers cannot target it.
    int access_rights = IBV_ACCESS_LOCAL_WRITE;
    if (remote_accessible)
        access_rights |= IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ;
    size_t max_mr = (size_t)globalConfig().max_mr_size;

    // Compute chunk limit based on EFA PTE (page table entry) constraints.
    // Each EFA NIC has a hardware limit on PTE entries (~24M).  The effective
    // per-NIC MR size limit depends on the backing page size:
    //   4KB pages  → 22M × 4KB  ≈ 88GB  (smaller than device max_mr_size)
    //   2MB hugepg → 22M × 2MB  ≈ 44TB  (device max_mr_size is the limit)
    // We detect the actual page size of the buffer and compute accordingly,
    // so hugepage-backed memory avoids unnecessary splitting.
    size_t page_size = detectBufferPageSize(addr);
    // KernelPageSize reads 4KB for transparent huge pages, yet the NIC maps a
    // THP-backed range with 2MB pages. For MADV_HUGEPAGE memory (e.g. Store
    // segments), fault the buffer in now and, if THP backs all of it, budget
    // PTEs at 2MB. Otherwise a large segment is partitioned so that each chunk
    // is reachable through only one or two NICs -- and on a single-NIC host a
    // segment above ~88GB cannot be registered at all.
    bool pre_touched = thp_plan != ThpPlan::kAuto;
    bool thp_budget = thp_plan == ThpPlan::kThpPartitioned;
    if (thp_budget) {
        page_size = kThpPageSize;  // checked THP-backed by the kAuto attempt
    } else if (thp_plan == ThpPlan::kAuto && page_size < kThpPageSize &&
               length >= kThpPageSize && hasHugepageAdvice(addr)) {
        int ret = preTouchMemory(addr, length);
        if (ret != 0) return ret;
        pre_touched = true;
        if (isThpBacked(addr, length)) {
            page_size = kThpPageSize;
            thp_budget = true;
        } else {
            LOG(INFO) << "EFA: " << addr << " (" << length
                      << " bytes) is not fully THP-backed, budgeting PTEs at "
                      << page_size << " bytes";
        }
    }
    size_t pte_limit = getMaxPteEntries() * page_size;
    // When max_mr_size is not configured, fall back to pte_limit so that
    // PTE-aware splitting still kicks in for large buffers on 4KB pages.
    size_t chunk_limit = (max_mr > 0) ? std::min(max_mr, pte_limit) : pte_limit;
    const size_t num_nics = context_list_.size();
    if (thp_plan == ThpPlan::kThpPartitioned && num_nics > 1) {
        // One 2MB-aligned share per NIC, so each NIC maps ~length / num_nics.
        size_t share = (length + num_nics - 1) / num_nics;
        share = (share + kThpPageSize - 1) / kThpPageSize * kThpPageSize;
        chunk_limit = std::min(chunk_limit, share);
    }
    LOG(INFO) << "Auto-split params: page_size=" << page_size
              << ", max_pte_entries=" << getMaxPteEntries()
              << ", pte_limit=" << pte_limit << ", max_mr_size=" << max_mr
              << ", chunk_limit=" << chunk_limit;

    // Determine chunk boundaries
    std::vector<std::pair<void*, size_t>> chunks;
    if (length > chunk_limit) {
        size_t offset = 0;
        while (offset < length) {
            size_t chunk_len = std::min(chunk_limit, length - offset);
            chunks.emplace_back(static_cast<char*>(addr) + offset, chunk_len);
            offset += chunk_len;
        }
        LOG(WARNING) << "Auto-splitting buffer " << addr << " (" << length
                     << " bytes) into " << chunks.size()
                     << " chunks of <= " << chunk_limit << " bytes each";
    } else {
        chunks.emplace_back(addr, length);
    }

    // Resolve location name once (based on original buffer).
    //
    // The Neuron probe deliberately runs ahead of the caller-supplied hint.  A
    // hint is normally authoritative, but a hint of "cpu:N" over Neuron HBM is
    // not merely imprecise: "cpu" opts the buffer into the preTouchMemory()
    // path below, which stores to every page from the CPU.  Callers whose
    // vocabulary is only "host or CUDA" would silently corrupt device memory,
    // so the probe wins and says so.  On hosts without Neuron devices the probe
    // is a cached bool, so this costs nothing.
    std::string resolved_name;
    int neuron_device = 0;
    if (neuronProbeAddress(addr, length, &neuron_device)) {
        resolved_name = neuronLocationName(neuron_device);
        if (name != kWildcardLocation && name != resolved_name) {
            LOG(WARNING) << "Ignoring location hint \"" << name
                         << "\" for Neuron HBM " << addr << " (" << length
                         << " bytes), registering it as " << resolved_name;
        } else {
            LOG(INFO) << "Registering Neuron HBM " << addr << " (" << length
                      << " bytes) as " << resolved_name;
        }
    } else if (name != kWildcardLocation) {
        resolved_name = name;
    } else {
        bool only_first_page = true;
        const std::vector<MemoryLocationEntry> entries =
            getMemoryLocation(addr, length, only_first_page);
        if (entries.empty()) return -1;
        resolved_name = entries[0].location;
    }

    // Pre-compute NIC assignments for each chunk.
    // Strategy: if total PTE usage per NIC fits within the PTE budget,
    // register ALL chunks on ALL NICs (full coverage → max throughput).
    // Otherwise fall back to disjoint per-NIC partition.
    size_t num_chunks = chunks.size();
    size_t total_pages_per_nic = length / page_size;
    bool use_full_coverage = (total_pages_per_nic <= getMaxPteEntries()) &&
                             thp_plan != ThpPlan::kThpPartitioned;

    // Narrow a DEVICE buffer to the NICs the topology reports as closest to
    // its GPU (MC_EFA_NIC_SELECTION=local, the default). See
    // buildLocalNicMap() for where the set comes from. Steady-state bandwidth
    // is unchanged: Topology::selectDevice() picks only from preferred_hca on
    // a first attempt, which is exactly this set, so keys on the other NICs
    // are used only by retries. What `local` gives up is retrying a device
    // buffer over a non-local NIC; MC_EFA_NIC_SELECTION=all restores that.
    //
    // Registering one buffer on N NICs costs ~N times one registration, and for
    // device memory the per-domain accumulation described above is paid once
    // per domain, so the two multiply. Measured on p5.48xlarge, 48 x 391 MB GPU
    // buffers registered serially: 123.7 s on 32 NICs, 17.6 s on 4, 4.4 s on 1.
    // On p6-b300.48xlarge (16 NICs, 2 per GPU) with vLLM TP8 registering its KV
    // cache, the slowest rank took 274 s on all NICs and 9 s on its local pair,
    // while GPU-to-GPU bandwidth was unchanged (8 GPUs: ~762 GB/s write either
    // way; 1 GPU: ~95 GB/s either way, i.e. its two local NICs).
    //
    // Host memory is deliberately excluded. It has no accumulation to amplify,
    // it is ~4x cheaper to register in the first place, and a host buffer has
    // no single owning device -- the topology's "cpu:N" preferred set is a NUMA
    // node's NICs, which is half the machine rather than a rail group.
    const std::vector<size_t>* local_nics = nullptr;
    if (!local_nic_map_.empty() && resolved_name.rfind("cpu", 0) != 0) {
        auto it = local_nic_map_.find(resolved_name);
        if (it != local_nic_map_.end()) local_nics = &it->second;
    }

    const NicPlan plan =
        planChunkNics(num_chunks, num_nics, local_nics, use_full_coverage);
    const std::vector<std::vector<size_t>>& nic_assignments = plan.assignments;
    auto log_chunk_nics = [&]() {
        for (size_t ci = 0; ci < num_chunks; ++ci) {
            std::string nic_list;
            for (size_t j = 0; j < nic_assignments[ci].size(); ++j) {
                if (j > 0) nic_list += ",";
                nic_list += std::to_string(nic_assignments[ci][j]);
            }
            LOG(WARNING) << "  chunk " << ci << " -> NICs [" << nic_list << "]";
        }
    };
    auto warn_local_not_applied = [&]() {
        if (!local_nics) return;
        LOG(WARNING) << "MC_EFA_NIC_SELECTION=local is not applied to "
                     << resolved_name << " buffer " << addr << ": "
                     << num_chunks << " chunks do not fit on its "
                     << local_nics->size() << " local NICs";
    };
    switch (plan.kind) {
        case NicPlanKind::kSingleLocal:
            if (globalConfig().trace) {
                LOG(INFO) << "EFA local NIC selection: " << addr << " ("
                          << resolved_name << ") on " << local_nics->size()
                          << "/" << num_nics << " NICs";
            }
            break;
        case NicPlanKind::kSingleAll:
            break;
        case NicPlanKind::kLocalCoverage:
            LOG(INFO) << "EFA local NIC selection: " << addr << " ("
                      << resolved_name << "), " << num_chunks << " chunks on "
                      << local_nics->size() << "/" << num_nics << " NICs";
            break;
        case NicPlanKind::kLocalPartition:
            LOG(WARNING) << "Local disjoint NIC partition for " << resolved_name
                         << ": PTE/NIC=" << total_pages_per_nic
                         << " exceeds budget=" << getMaxPteEntries();
            log_chunk_nics();
            break;
        case NicPlanKind::kFullCoverage:
            LOG(WARNING) << "Full NIC coverage: " << num_chunks << " chunks × "
                         << num_nics
                         << " NICs (total PTE/NIC=" << total_pages_per_nic
                         << ", budget=" << getMaxPteEntries() << ")";
            break;
        case NicPlanKind::kPartition:
            if (thp_plan == ThpPlan::kThpPartitioned) {
                LOG(WARNING) << "Disjoint NIC partition: full-coverage "
                                "registration failed";
            } else {
                LOG(WARNING)
                    << "Disjoint NIC partition: PTE/NIC=" << total_pages_per_nic
                    << " exceeds budget=" << getMaxPteEntries();
            }
            warn_local_not_applied();
            log_chunk_nics();
            break;
        case NicPlanKind::kRoundRobin: {
            size_t pte_budget = getMaxPteEntries();
            std::vector<size_t> pages_per_nic(num_nics, 0);
            for (size_t ci = 0; ci < num_chunks; ++ci) {
                pages_per_nic[nic_assignments[ci][0]] +=
                    chunks[ci].second / page_size;
            }
            for (size_t n = 0; n < num_nics; ++n) {
                if (pages_per_nic[n] <= pte_budget) continue;
                LOG(ERROR) << "Buffer requires " << num_chunks << " chunks ("
                           << length << " bytes) but per-NIC PTE budget ("
                           << pte_budget << " entries, page_size=" << page_size
                           << ") is exceeded even with round-robin across "
                           << num_nics << " NICs";
                return ERR_INVALID_ARGUMENT;
            }
            LOG(WARNING) << "Round-robin NIC assignment: " << num_chunks
                         << " chunks across " << num_nics << " NICs";
            warn_local_not_applied();
            for (size_t ci = 0; ci < num_chunks; ++ci) {
                LOG(WARNING) << "  chunk " << ci << " ("
                             << chunks[ci].second / (1024 * 1024)
                             << " MB) -> NIC " << nic_assignments[ci][0];
            }
            break;
        }
    }

    auto rollbackChunks = [&](size_t up_to_ci) {
        for (size_t ri = 0; ri <= up_to_ci; ++ri) {
            for (size_t nic_idx : nic_assignments[ri]) {
                context_list_[nic_idx]->unregisterMemoryRegion(
                    chunks[ri].first);
            }
        }
    };

    // The 2MB budget registers every NIC on the whole buffer, which can fail
    // with ENOMEM on a NIC that would still take its share of the buffer. If
    // the first chunk fails, nothing has been published to metadata yet, so
    // retry: first at 2MB with the buffer partitioned across NICs (a single
    // NIC has nothing to partition), then with the 4KB partitioned plan.
    auto nextThpPlan = [&](size_t ci) {
        if (!thp_budget || ci != 0) return thp_plan;
        ThpPlan next = thp_plan == ThpPlan::kAuto && num_nics > 1
                           ? ThpPlan::kThpPartitioned
                           : ThpPlan::kBasePages;
        LOG(WARNING) << "EFA: registering " << addr << " (" << length
                     << " bytes) with the 2MB THP PTE budget failed, retrying "
                     << (next == ThpPlan::kThpPartitioned
                             ? "with the buffer partitioned across NICs"
                             : "with the 4KB budget");
        return next;
    };

    // Register each chunk on its assigned NICs
    for (size_t ci = 0; ci < chunks.size(); ++ci) {
        void* chunk_addr = chunks[ci].first;
        size_t chunk_len = chunks[ci].second;
        const auto& assigned_nics = nic_assignments[ci];

        // preTouchMemory does a CPU-side store to each page, which segfaults
        // on GPU VRAM (cudaMalloc'd pointers). Restrict it to host memory.
        bool is_host_mem = resolved_name.rfind("cpu", 0) == 0;
        bool do_pre_touch = is_host_mem && context_list_.size() > 0 &&
                            std::thread::hardware_concurrency() >= 4 &&
                            chunk_len >= (size_t)4 * 1024 * 1024 * 1024;
        if (do_pre_touch && !pre_touched) {
            int ret = preTouchMemory(chunk_addr, chunk_len);
            if (ret != 0) {
                if (ci > 0) rollbackChunks(ci - 1);
                return ret;
            }
        }

        int use_parallel_reg = 0;
        if (!force_sequential) {
            use_parallel_reg = globalConfig().parallel_reg_mr;
            if (use_parallel_reg == -1) {
                use_parallel_reg = assigned_nics.size() > 1 && do_pre_touch;
            }
        }

        auto reg_start = std::chrono::steady_clock::now();

        // One NIC gains nothing from a thread; the sequential path below
        // handles it (and an empty list) without indexing assigned_nics[0].
        if (use_parallel_reg && assigned_nics.size() > 1) {
            std::vector<std::thread> reg_threads;
            reg_threads.reserve(assigned_nics.size());
            std::vector<int> ret_codes(assigned_nics.size(), 0);
            const int ar = access_rights;

            // Register the first NIC on its own before fanning out. Its
            // long-term pin migrates any pages the kernel cannot pin in place
            // (e.g. pages in CMA pageblocks). If all NICs pin the same pages
            // at once, the pins race: one NIC holds a page while the others
            // try to migrate it, and every NIC but one fails with ENOMEM.
            ret_codes[0] =
                context_list_[assigned_nics[0]]->registerMemoryRegion(
                    chunk_addr, chunk_len, ar);
            for (size_t j = ret_codes[0] == 0 ? 1 : assigned_nics.size();
                 j < assigned_nics.size(); ++j) {
                size_t nic_idx = assigned_nics[j];
                reg_threads.emplace_back([this, &ret_codes, j, nic_idx,
                                          chunk_addr, chunk_len, ar]() {
                    ret_codes[j] = context_list_[nic_idx]->registerMemoryRegion(
                        chunk_addr, chunk_len, ar);
                });
            }

            for (auto& thread : reg_threads) {
                thread.join();
            }

            for (size_t j = 0; j < ret_codes.size(); ++j) {
                if (ret_codes[j] != 0) {
                    LOG(ERROR)
                        << "Failed to register memory region chunk " << ci
                        << " with EFA context " << assigned_nics[j];
                    rollbackChunks(ci);
                    ThpPlan next = nextThpPlan(ci);
                    if (next != thp_plan)
                        return registerLocalMemoryInternal(
                            addr, length, name, remote_accessible,
                            update_metadata, force_sequential, next);
                    return ret_codes[j];
                }
            }
        } else {
            for (size_t nic_idx : assigned_nics) {
                int ret = context_list_[nic_idx]->registerMemoryRegion(
                    chunk_addr, chunk_len, access_rights);
                if (ret) {
                    LOG(ERROR) << "Failed to register memory region chunk "
                               << ci << " with EFA context " << nic_idx;
                    rollbackChunks(ci);
                    ThpPlan next = nextThpPlan(ci);
                    if (next != thp_plan)
                        return registerLocalMemoryInternal(
                            addr, length, name, remote_accessible,
                            update_metadata, force_sequential, next);
                    return ret;
                }
            }
        }

        auto reg_end = std::chrono::steady_clock::now();
        auto reg_duration_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(reg_end -
                                                                  reg_start)
                .count();

        // Per-chunk detail is trace-only: a batch registration emits one of
        // these per chunk, which is ~1450 lines at Kimi-K3 startup. Note that
        // reg_duration_ms is the wall time this thread spent in the call, so
        // when several buffers register concurrently it includes time waiting
        // on the provider's locks, not just this chunk's own work -- compare it
        // against the batch total logged by registerLocalMemoryBatch().
        if (globalConfig().trace) {
            LOG(INFO) << "EFA registerMemoryRegion: chunk " << ci << "/"
                      << chunks.size() << ", addr=" << chunk_addr
                      << ", length=" << chunk_len
                      << ", nics=" << assigned_nics.size() << "/"
                      << context_list_.size()
                      << ", parallel=" << (use_parallel_reg ? "true" : "false")
                      << ", duration=" << reg_duration_ms << "ms";
        }

        // Collect keys: assigned NICs have valid keys, others get 0.
        // On EFA lkey() and rkey() are the same fi_mr_key(), and the segment
        // descriptor (lkeys included) goes to every peer that opens it. So a
        // buffer without remote_accessible publishes only a non-zero
        // placeholder lkey: the post path takes the local MR from mrDesc(),
        // and selectDevice() only checks which NICs hold a non-zero key.
        // Libfabric before 2.6 registers every EFA MR with remote access
        // whatever fi_mr_reg is asked for, so the real key must not leak.
        BufferDesc buffer_desc;
        for (auto& context : context_list_) {
            uint64_t key = context->lkey(chunk_addr);
            if (remote_accessible) {
                buffer_desc.lkey.push_back(key);
                buffer_desc.rkey.push_back(context->rkey(chunk_addr));
            } else {
                buffer_desc.lkey.push_back(key ? kLocalOnlyKey : 0);
            }
        }

        buffer_desc.name = resolved_name;
        buffer_desc.addr = (uint64_t)chunk_addr;
        buffer_desc.length = chunk_len;
        int rc = metadata_->addLocalMemoryBuffer(buffer_desc, update_metadata);
        if (rc) {
            rollbackChunks(ci);
            return rc;
        }
    }

    // Track chunks and NIC assignments for unregistration
    if (chunks.size() > 1) {
        std::lock_guard<std::mutex> lock(chunk_map_mutex_);
        std::vector<ChunkRegistration> regs;
        regs.reserve(chunks.size());
        for (size_t ci = 0; ci < chunks.size(); ++ci) {
            regs.push_back({(uint64_t)chunks[ci].first, nic_assignments[ci]});
        }
        chunk_map_[(uint64_t)addr] = std::move(regs);
    }

    return 0;
}

int EfaTransport::unregisterLocalMemory(void* addr, bool update_metadata) {
    return unregisterLocalMemoryInternal(addr, update_metadata, false);
}

int EfaTransport::unregisterLocalMemoryInternal(void* addr,
                                                bool update_metadata,
                                                bool force_sequential) {
    // Check if this buffer was split into chunks (per-NIC partition)
    std::vector<ChunkRegistration> chunk_regs;
    {
        std::lock_guard<std::mutex> lock(chunk_map_mutex_);
        auto it = chunk_map_.find((uint64_t)addr);
        if (it != chunk_map_.end()) {
            // Copy, but keep the entry until the whole unregister succeeds:
            // a retry re-enumerates the chunks through this map. Same contract
            // as RdmaTransport (Mooncake#2017); moving the entry out here left
            // the remaining chunks registered but unreachable when a later
            // chunk failed to unregister.
            chunk_regs = it->second;
        }
    }

    if (!chunk_regs.empty()) {
        // Unregister every chunk even if one fails; report the first error and
        // keep the chunk_map_ entry until all MR deregistrations succeed so a
        // retry re-runs the whole cleanup (same contract as RdmaTransport,
        // Mooncake#2017). Moving the entry out of the map first left the
        // remaining chunks registered but unreachable to any later retry.
        int first_err = 0;
        for (auto& reg : chunk_regs) {
            void* ca = (void*)reg.addr;
            // update_metadata=false: publish once after all chunks left the
            // local desc instead of republishing the whole segment per chunk.
            int rc = metadata_->removeLocalMemoryBuffer(ca, false);
            // ERR_ADDRESS_NOT_REGISTERED means an earlier attempt already
            // removed this chunk's metadata and then failed partway through
            // deregistration: tolerate it so the retry reaches the MR cleanup.
            if (rc && rc != ERR_ADDRESS_NOT_REGISTERED && !first_err) {
                LOG(ERROR) << "Failed to remove chunk metadata at " << ca;
                first_err = rc;
            }
        }

        int mr_err = 0;
        for (auto& reg : chunk_regs) {
            void* ca = (void*)reg.addr;
            for (size_t nic_idx : reg.nic_indices) {
                int ret = context_list_[nic_idx]->unregisterMemoryRegion(ca);
                if (ret && !mr_err) {
                    LOG(ERROR) << "Failed to unregister chunk " << ca
                               << " with EFA context " << nic_idx;
                    mr_err = ret;
                }
            }
        }

        if (!mr_err) {
            std::lock_guard<std::mutex> lock(chunk_map_mutex_);
            chunk_map_.erase((uint64_t)addr);
        }
        if (!first_err) first_err = mr_err;
        if (mr_err) return first_err;

        // Publish the removals even when a metadata removal failed: the local
        // desc no longer lists these chunks either way, and a stale
        // advertisement would keep peers targeting MRs that are already gone.
        int pub_rc = 0;
        if (update_metadata) pub_rc = metadata_->updateLocalSegmentDesc();
        if (!pub_rc && !first_err) return 0;
        return first_err ? first_err : pub_rc;
    }

    // Non-chunked buffer: original path
    int rc = metadata_->removeLocalMemoryBuffer(addr, update_metadata);
    if (rc) return rc;

    int use_parallel_unreg = 0;
    if (!force_sequential) {
        use_parallel_unreg = globalConfig().parallel_reg_mr;
        if (use_parallel_unreg == -1) {
            use_parallel_unreg = context_list_.size() > 1;
        }
    }

    if (use_parallel_unreg) {
        std::vector<std::thread> unreg_threads;
        unreg_threads.reserve(context_list_.size());
        std::vector<int> ret_codes(context_list_.size(), 0);

        for (size_t i = 0; i < context_list_.size(); ++i) {
            unreg_threads.emplace_back([this, &ret_codes, i, addr]() {
                ret_codes[i] = context_list_[i]->unregisterMemoryRegion(addr);
            });
        }

        for (auto& thread : unreg_threads) {
            thread.join();
        }

        for (size_t i = 0; i < ret_codes.size(); ++i) {
            if (ret_codes[i] != 0) {
                LOG(ERROR)
                    << "Failed to unregister memory region with EFA context "
                    << i;
                return ret_codes[i];
            }
        }
    } else {
        for (size_t i = 0; i < context_list_.size(); ++i) {
            int ret = context_list_[i]->unregisterMemoryRegion(addr);
            if (ret) {
                LOG(ERROR)
                    << "Failed to unregister memory region with EFA context "
                    << i;
                return ret;
            }
        }
    }

    return 0;
}

int EfaTransport::allocateLocalSegmentID() {
    auto desc = std::make_shared<SegmentDesc>();
    if (!desc) return ERR_MEMORY;
    desc->name = local_server_name_;
    desc->protocol = "efa";
    for (auto& entry : context_list_) {
        TransferMetadata::DeviceDesc device_desc;
        device_desc.name = entry->deviceName();
        device_desc.lid = entry->lid();
        device_desc.gid = entry->gid();
        desc->devices.push_back(device_desc);
    }
    desc->topology = *(local_topology_.get());
    metadata_->addLocalSegment(LOCAL_SEGMENT_ID, local_server_name_,
                               std::move(desc));
    return 0;
}

// Optional concurrency cap for the batch register/unregister fan-out below, set
// via MC_MAX_CONCURRENT_REG_MR. Unset (0) means unbounded -- one thread per
// buffer, which is what these entry points have always done.
//
// The cap is PER PROCESS, and registration is CPU-bound page-pinning, so what
// matters is cap x processes against the core count. Measured on p5.48xlarge
// (192 cores) replaying Kimi-K3's KV registration as SGLang issues it -- one
// TransferEngine per TP rank, 182 GPU buffers of 2.5 KB to 391 MB each, slowest
// rank -- the optimum tracks the cores and not the cap:
//
//   8 ranks, 192 cores -> cap 16 (99.8 s);  cap 64 is 1.8x slower
//   4 ranks, 192 cores -> cap 32 (89.2 s);  same 128 threads as above
//   8 ranks,  64 cores -> cap  8 (121.3 s); 64 threads, tracks the budget
//
// So a good value is roughly cores/processes. Oversubscribing costs more than
// undersubscribing. This cannot be a built-in default because a single engine
// does not know how many peer processes share the node; picking one from the
// core count alone would oversubscribe by exactly the rank count.
//
// Input order matters as much as the cap: at cap 16 the same batch takes 43 s
// in SGLang's pool order but 95-98 s largest-first. Unbounded ignores order
// (99-128 s) since nothing queues. Largest-first being worst is backwards from
// longest-processing-time scheduling and is unexplained, so no sort is applied
// here yet -- another reason the cap stays opt-in rather than a default.
// Invert the topology's per-location preferred_hca lists into indices into the
// NIC set the transport actually opened. `Topology::discover()` already
// computes what matters here: for a "cuda:N" entry, preferred_hca holds the
// HCAs at the minimum PCI distance from that GPU, restricted to its NUMA node.
// On p5.48xlarge each GPU and 4 of the 32 EFA devices sit under the same PCIe
// root complex, so preferred_hca is exactly those 4 -- the same set NIXL's
// libfabric plugin derives from hwloc in getEfaDevicesForPci(). No new PCI walk
// needed.
//
// Preferred rather than avail: avail_hca is "every other NIC", which is the
// all-NICs behavior this exists to avoid.
std::unordered_map<std::string, std::vector<size_t>>
EfaTransport::buildLocalNicMap(const TopologyMatrix& matrix,
                               const std::vector<std::string>& device_names) {
    // A preferred HCA can be missing from `device_names`: non-EFA devices are
    // filtered out of context_list_, and an EFA device whose construct()
    // failed was dropped. A location left with no NIC has no entry, so the
    // caller's lookup miss falls back to all NICs.
    return buildPreferredNicIndexMap(matrix, device_names);
}

int EfaTransport::indexTopologyOverDevices(
    const Topology& topology, const std::vector<std::string>& device_names,
    Topology& indexed) {
    if (device_names.empty()) return ERR_DEVICE_NOT_FOUND;
    // parse() keeps only the listed HCAs, each entry in its own order, and
    // resolves fresh indices for them.
    return indexed.parse(topology.toString(), device_names);
}

EfaTransport::NicPlan EfaTransport::planChunkNics(
    size_t num_chunks, size_t num_nics, const std::vector<size_t>* local_nics,
    bool full_coverage) {
    NicPlan plan{NicPlanKind::kSingleAll, {}};
    if (num_chunks == 0) return plan;
    plan.assignments.resize(num_chunks);

    std::vector<size_t> all_nics(num_nics);
    for (size_t n = 0; n < num_nics; ++n) all_nics[n] = n;

    // The first chunks take one NIC more when the count does not divide evenly.
    auto partition = [&](const std::vector<size_t>& nics) {
        size_t per = nics.size() / num_chunks;
        size_t extra = nics.size() % num_chunks;
        for (size_t ci = 0; ci < num_chunks; ++ci) {
            size_t start = ci * per + std::min(ci, extra);
            size_t count = per + (ci < extra ? 1 : 0);
            plan.assignments[ci].assign(nics.begin() + start,
                                        nics.begin() + start + count);
        }
    };

    if (num_chunks == 1) {
        plan.kind =
            local_nics ? NicPlanKind::kSingleLocal : NicPlanKind::kSingleAll;
        plan.assignments[0] = local_nics ? *local_nics : all_nics;
    } else if (local_nics && full_coverage) {
        plan.kind = NicPlanKind::kLocalCoverage;
        for (auto& nics : plan.assignments) nics = *local_nics;
    } else if (local_nics && num_chunks <= local_nics->size()) {
        plan.kind = NicPlanKind::kLocalPartition;
        partition(*local_nics);
    } else if (full_coverage) {
        plan.kind = NicPlanKind::kFullCoverage;
        for (auto& nics : plan.assignments) nics = all_nics;
    } else if (num_chunks <= num_nics) {
        plan.kind = NicPlanKind::kPartition;
        partition(all_nics);
    } else {
        plan.kind = NicPlanKind::kRoundRobin;
        for (size_t ci = 0; ci < num_chunks; ++ci) {
            plan.assignments[ci] = {ci % num_nics};
        }
    }
    return plan;
}

int EfaTransport::registerLocalMemoryBatch(
    const std::vector<EfaTransport::BufferEntry>& buffer_list,
    const std::string& location) {
    auto start = std::chrono::steady_clock::now();

    int first_error = runBoundedRegMrBatch(buffer_list.size(), [&](size_t i) {
        int ret = registerLocalMemoryInternal(buffer_list[i].addr,
                                              buffer_list[i].length, location,
                                              true, false, true);
        if (ret) {
            LOG(WARNING) << "EfaTransport: Failed to register memory: addr "
                         << buffer_list[i].addr << " length "
                         << buffer_list[i].length;
        }
        return ret;
    });

    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - start)
                       .count();
    LOG(INFO) << "EfaTransport: registered " << buffer_list.size()
              << " buffers on "
              << std::min(buffer_list.size(), maxConcurrentRegMr())
              << " threads in " << elapsed << "ms";

    if (first_error) return first_error;

    return metadata_->updateLocalSegmentDesc();
}

int EfaTransport::unregisterLocalMemoryBatch(
    const std::vector<void*>& addr_list) {
    int first_error = runBoundedRegMrBatch(addr_list.size(), [&](size_t i) {
        int ret = unregisterLocalMemoryInternal(addr_list[i], false, true);
        if (ret) {
            LOG(WARNING) << "EfaTransport: Failed to unregister memory: addr "
                         << addr_list[i];
        }
        return ret;
    });

    int metadata_ret = metadata_->updateLocalSegmentDesc();
    return first_error ? first_error : metadata_ret;
}

int EfaTransport::warmupSegment(const std::string& segment_name) {
    if (!metadata_) {
        LOG(ERROR) << "EfaTransport::warmupSegment: metadata_ is null";
        return ERR_INVALID_ARGUMENT;
    }
    if (segment_name.empty() || segment_name == local_server_name_) {
        // Loopback / empty name — nothing to pre-connect.
        return 0;
    }

    auto desc = metadata_->getSegmentDescByName(segment_name);
    if (!desc) {
        LOG(ERROR) << "EfaTransport::warmupSegment: segment '" << segment_name
                   << "' not found in metadata (did you openSegment() first?)";
        return ERR_INVALID_ARGUMENT;
    }
    if (desc->devices.empty()) {
        LOG(WARNING) << "EfaTransport::warmupSegment: segment '" << segment_name
                     << "' has no devices";
        return 0;
    }

    // Build peer_nic_path list: "<segment_name>@<device_name>" for each NIC.
    std::vector<std::string> peer_paths;
    peer_paths.reserve(desc->devices.size());
    for (const auto& dev : desc->devices) {
        peer_paths.emplace_back(segment_name + "@" + dev.name);
    }

    auto t0 = std::chrono::steady_clock::now();
    size_t n_pairs = context_list_.size() * peer_paths.size();

    // Idempotent short-circuit: if every (local_ctx, peer_nic) pair already
    // has a connected endpoint, skip the whole async dispatch. Matters for
    // callers that invoke warmupSegment per request loop — without this the
    // 256-thread fan-out runs every time even though there is no work to do.
    size_t already_ready = 0;
    for (auto& ctx : context_list_) {
        for (const auto& path : peer_paths) {
            auto ep = ctx->peekEndpoint(path);
            if (ep && ep->connected()) ++already_ready;
        }
    }
    if (already_ready == n_pairs) {
        VLOG(1) << "EfaTransport::warmupSegment('" << segment_name << "'): all "
                << n_pairs << " endpoints already connected, "
                << "skipping";
        return 0;
    }

    // Warm up every (local_ctx, peer_nic) pair concurrently.  Under the
    // shared-endpoint model each warmup is just a handshake RPC +
    // fi_av_insert (no fi_endpoint, no fi_enable), so the critical path is
    // max(handshake RTT), not sum.  We still dispatch with std::async for
    // concurrency, but total wall time is typically ms-level.
    std::vector<std::future<int>> futs;
    futs.reserve(n_pairs);
    for (auto& ctx : context_list_) {
        for (const auto& path : peer_paths) {
            futs.emplace_back(
                std::async(std::launch::async, [ctx, path]() -> int {
                    auto ep = ctx->endpoint(path);
                    if (!ep) {
                        LOG(WARNING) << "warmupSegment: endpoint() returned "
                                        "null for "
                                     << path;
                        return -1;
                    }
                    if (ep->connected()) return 0;
                    int rc = ep->setupConnectionsByActive();
                    if (rc != 0) {
                        // Handshake failed: drop the peer handle so the AV
                        // slot is freed and the next warmup retry starts
                        // clean.  Cheap under the shared-endpoint model —
                        // no fi_endpoint teardown required.
                        //
                        // ...IfIdle so we never fi_av_remove() a slot another
                        // handle is still posting on: warmup runs concurrently
                        // with regular traffic.  A busy peer keeps its handle
                        // and is only retried when a later call path reaches
                        // it (see deleteEndpointIfIdle).
                        ctx->deleteEndpointIfIdle(path);
                    }
                    return rc;
                }));
        }
    }
    int ok = 0, fail = 0;
    for (auto& f : futs) {
        int rc = f.get();
        if (rc == 0)
            ++ok;
        else
            ++fail;
    }
    auto elapsed =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - t0)
            .count();
    LOG(INFO) << "EfaTransport::warmupSegment('" << segment_name << "'): " << ok
              << "/" << n_pairs << " endpoints connected (" << fail
              << " failed) in " << elapsed << "s (" << context_list_.size()
              << " local NICs × " << peer_paths.size() << " peer NICs)";
    return fail == 0 ? 0 : ERR_ENDPOINT;
}

Status EfaTransport::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries) {
    auto& batch_desc = *((BatchDesc*)(batch_id));
    if (batch_desc.task_list.size() + entries.size() > batch_desc.batch_size) {
        LOG(ERROR) << "EfaTransport: Exceed the limitation of current batch's "
                      "capacity";
        return Status::InvalidArgument(
            "EfaTransport: Exceed the limitation of capacity, batch id: " +
            std::to_string(batch_id));
    }

    size_t task_id = batch_desc.task_list.size();
    batch_desc.task_list.resize(task_id + entries.size());
    std::vector<TransferTask*> task_list;
    for (auto& request : entries) {
        auto& task = batch_desc.task_list[task_id];
        ++task_id;
        task.batch_id = batch_id;
#ifdef USE_ASCEND_HETEROGENEOUS
        task.request = const_cast<TransferRequest*>(&request);
#else
        task.request = &request;
#endif
        task_list.push_back(&task);
    }
    return submitTransferTask(task_list);
}

// Bytes from `address` to the end of the registered chunk that covers it, or 0
// if no chunk does.  `last_buffer_idx` caches the previous hit so that slicing
// one request across a seam does not rescan the buffer list per slice.
//
// registerLocalMemoryInternal() splits a buffer larger than
// min(max_mr_size, per-NIC PTE budget) into several chunks and publishes one
// BufferDesc per chunk, so what the caller registered as a single contiguous
// range can be several MRs here -- on either side of the transfer.
static uint64_t efaBytesUntilChunkEnd(
    const TransferMetadata::SegmentDesc* segment_desc, uint64_t address,
    bool require_remote_key, size_t& last_buffer_idx) {
    if (!segment_desc || segment_desc->buffers.empty()) return 0;

    auto is_valid_buffer = [&](const TransferMetadata::BufferDesc& buffer) {
        const auto& keys = require_remote_key ? buffer.rkey : buffer.lkey;
        if (keys.empty()) return false;
        if (address < buffer.addr || address - buffer.addr >= buffer.length)
            return false;
        // A chunk under the disjoint per-NIC partition carries a zero key for
        // every NIC it was not registered on (see the nic_assignments fan-out
        // in registerLocalMemoryInternal).  All-zero means no NIC can serve it
        // and selectDevice() will reject it, so capping a slice at such a chunk
        // would only turn one miss into several.
        for (auto key : keys)
            if (key != 0) return true;
        return false;
    };

    if (last_buffer_idx < segment_desc->buffers.size()) {
        const auto& buffer = segment_desc->buffers[last_buffer_idx];
        if (is_valid_buffer(buffer)) {
            return buffer.length - (address - buffer.addr);
        }
    }

    uint64_t max_remaining = 0;
    for (size_t i = 0; i < segment_desc->buffers.size(); ++i) {
        const auto& buffer = segment_desc->buffers[i];
        if (is_valid_buffer(buffer)) {
            uint64_t remaining = buffer.length - (address - buffer.addr);
            if (remaining > max_remaining) {
                max_remaining = remaining;
                last_buffer_idx = i;
            }
        }
    }
    return max_remaining;
}

// Slice length for a request, capped at the nearest registration boundary.
//
// Unlike RDMA this deliberately does not cut at globalConfig().slice_size: EFA
// posts one WR per slice and SRD handles multi-MB messages natively, so a
// request that stays inside one chunk on both sides still becomes exactly one
// slice, as before.  The one thing that does force a split is an MR boundary --
// a single fi_write/fi_read carries one lkey and one rkey, so a slice may not
// straddle two chunks on either side.
struct EfaSliceLengthCalculator {
    const Transport::TransferRequest& request;
    const TransferMetadata::SegmentDesc* local_desc;
    const TransferMetadata::SegmentDesc* target_desc;

    size_t src_buffer_idx = 0;
    size_t tgt_buffer_idx = 0;

    inline size_t calculate(uint64_t offset) {
        uint64_t slice_length = request.length - offset;

        const uint64_t src_rem = efaBytesUntilChunkEnd(
            local_desc, reinterpret_cast<uint64_t>(request.source) + offset,
            false, src_buffer_idx);
        if (src_rem > 0) slice_length = std::min(slice_length, src_rem);

        const uint64_t tgt_rem = efaBytesUntilChunkEnd(
            target_desc, request.target_offset + offset, true, tgt_buffer_idx);
        if (tgt_rem > 0) slice_length = std::min(slice_length, tgt_rem);

        return static_cast<size_t>(slice_length);
    }
};

Status EfaTransport::submitTransferTask(
    const std::vector<TransferTask*>& task_list) {
    std::unordered_map<std::shared_ptr<EfaContext>, std::vector<Slice*>>
        slices_to_post;
    std::unordered_map<SegmentID, std::shared_ptr<SegmentDesc>>
        target_segment_descs;
    std::unordered_set<SegmentID> refreshed_targets;
    auto local_segment_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    assert(local_segment_desc.get());
    const int kMaxRetryCount = globalConfig().retry_cnt;

    auto fail_unposted_slices = [&]() {
        for (auto& entry : slices_to_post)
            for (auto* slice : entry.second) slice->markFailed();
        slices_to_post.clear();
    };

    for (size_t index = 0; index < task_list.size(); ++index) {
        assert(task_list[index]);
        auto& task = *task_list[index];
        assert(task.request);
        auto& request = *task.request;

        if (request.length == 0) continue;

        // The slice length is capped against the peer's chunk boundaries too,
        // so the target descriptor is needed here and not only in
        // EfaContext::submitPostSend().  Cache it per target_id: a batch
        // normally aims every request at the same segment.
        auto target_desc_it = target_segment_descs.find(request.target_id);
        if (target_desc_it == target_segment_descs.end()) {
            target_desc_it =
                target_segment_descs
                    .emplace(request.target_id,
                             metadata_->getSegmentDescByID(request.target_id))
                    .first;
        }
        // The cached descriptor can predate buffers the peer registered since,
        // e.g. a Store client that mounts its segment in several chunks and
        // takes traffic for the first ones while it registers the rest. Fetch
        // it again, once per target in this call, when it does not cover the
        // destination.
        size_t probe_idx = SIZE_MAX;
        if (!refreshed_targets.count(request.target_id) &&
            efaBytesUntilChunkEnd(
                target_desc_it->second.get(), request.target_offset,
                /*require_remote_key=*/true, probe_idx) == 0) {
            refreshed_targets.insert(request.target_id);
            auto fresh = metadata_->getSegmentDescByID(request.target_id,
                                                       /*force_update=*/true);
            if (fresh) target_desc_it->second = std::move(fresh);
        }
        const auto& target_segment_desc = target_desc_it->second;

        // Find which buffer and preferred device covers this request.  This can
        // only succeed when the whole request fits in one local chunk, which is
        // the common case; a request that straddles a seam falls through to the
        // per-slice selection in the loop below.
        int request_buffer_id = -1, request_device_id = -1;
        if (selectDevice(local_segment_desc.get(), (uint64_t)request.source,
                         request.length, request_buffer_id, request_device_id,
                         0,
                         /*require_remote_key=*/false)) {
            request_buffer_id = -1;
            request_device_id = -1;
        }
        // selectDevice() returns an index into the HCA space and validates it
        // against the buffer keys only, so bound it before indexing
        // context_list_. Dropping to the retry path is the right recovery: it
        // re-selects, and its own check covers context_list_ as well.
        if (request_device_id >= 0 &&
            (static_cast<size_t>(request_device_id) >= context_list_.size() ||
             !context_list_[request_device_id] ||
             !context_list_[request_device_id]->active())) {
            request_buffer_id = -1;
            request_device_id = -1;
        }

        EfaSliceLengthCalculator slice_calc{request, local_segment_desc.get(),
                                            target_segment_desc.get()};
        for (uint64_t offset = 0; offset < request.length;) {
            size_t slice_length = slice_calc.calculate(offset);
            // Neither side reported a covering chunk (nothing registered at
            // this address): keep the old whole-request behavior and let the
            // selection below produce the ERR_ADDRESS_NOT_REGISTERED.  A zero
            // here would otherwise spin forever.
            if (slice_length == 0) slice_length = request.length - offset;

            char* source_addr = (char*)request.source + offset;

            // The whole-request selection covers every slice when it succeeded:
            // it means one local chunk spans the entire request, and only the
            // target side is forcing the split.
            int buffer_id = request_buffer_id, device_id = request_device_id;
            bool found_device = (buffer_id >= 0 && device_id >= 0);
            int retry_cnt = request.advise_retry_cnt;
            while (retry_cnt < kMaxRetryCount && !found_device) {
                if (selectDevice(local_segment_desc.get(),
                                 (uint64_t)source_addr, slice_length, buffer_id,
                                 device_id, retry_cnt++,
                                 /*require_remote_key=*/false))
                    continue;
                if (device_id >= 0 &&
                    static_cast<size_t>(device_id) < context_list_.size() &&
                    context_list_[device_id] &&
                    context_list_[device_id]->active()) {
                    found_device = true;
                    break;
                }
            }
            if (!found_device) {
                LOG(ERROR) << "Memory region not registered by any active EFA "
                              "device(s): "
                           << (void*)source_addr;
                fail_unposted_slices();
                return Status::AddressNotRegistered(
                    "Memory region not registered by any active EFA "
                    "device(s): " +
                    std::to_string(reinterpret_cast<uintptr_t>(source_addr)));
            }

            Slice* slice = getSliceCache().allocate();
            assert(slice);
            slice->peer_nic_path.clear();
            slice->rdma.dest_rkey = 0;

            slice->source_addr = source_addr;
            slice->length = slice_length;
            slice->opcode = request.opcode;
            slice->rdma.dest_addr = request.target_offset + offset;
            slice->rdma.retry_cnt = request.advise_retry_cnt;
            slice->rdma.max_retry_cnt = kMaxRetryCount;
            slice->task = &task;
            slice->target_id = request.target_id;
            slice->status = Slice::PENDING;
            slice->ts = 0;
            task.slice_list.push_back(slice);

            slice->rdma.source_lkey =
                local_segment_desc->buffers[buffer_id].lkey[device_id];
            slices_to_post[context_list_[device_id]].push_back(slice);
            __sync_fetch_and_add(&task.total_bytes, slice->length);
            __sync_fetch_and_add(&task.slice_count, 1);

            offset += slice_length;
        }
    }

    for (auto& entry : slices_to_post)
        if (!entry.second.empty()) entry.first->submitPostSend(entry.second);
    return Status::OK();
}

Status EfaTransport::getTransferStatus(BatchID batch_id,
                                       std::vector<TransferStatus>& status) {
    auto& batch_desc = *((BatchDesc*)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    status.resize(task_count);
    for (size_t task_id = 0; task_id < task_count; task_id++) {
        auto& task = batch_desc.task_list[task_id];
        uint64_t success_slice_count =
            __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
        uint64_t failed_slice_count =
            __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
        // Completion counters publish the preceding byte updates.
        status[task_id].transferred_bytes =
            __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
        if (success_slice_count + failed_slice_count == task.slice_count) {
            if (failed_slice_count)
                status[task_id].s = TransferStatusEnum::FAILED;
            else
                status[task_id].s = TransferStatusEnum::COMPLETED;
            task.is_finished = true;
        } else {
            status[task_id].s = TransferStatusEnum::WAITING;
        }
    }
    return Status::OK();
}

Status EfaTransport::getTransferStatus(BatchID batch_id, size_t task_id,
                                       TransferStatus& status) {
    auto& batch_desc = *((BatchDesc*)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    if (task_id >= task_count) {
        return Status::InvalidArgument(
            "EfaTransport::getTransportStatus invalid argument, batch id: " +
            std::to_string(batch_id));
    }
    auto& task = batch_desc.task_list[task_id];
    uint64_t success_slice_count =
        __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
    uint64_t failed_slice_count =
        __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
    // Completion counters publish the preceding byte updates.
    status.transferred_bytes =
        __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
    if (success_slice_count + failed_slice_count == task.slice_count) {
        if (failed_slice_count)
            status.s = TransferStatusEnum::FAILED;
        else
            status.s = TransferStatusEnum::COMPLETED;
        task.is_finished = true;
    } else {
        status.s = TransferStatusEnum::WAITING;
    }
    return Status::OK();
}

EfaTransport::SegmentID EfaTransport::getSegmentID(
    const std::string& segment_name) {
    return metadata_->getSegmentID(segment_name);
}

int EfaTransport::onSetupEfaConnections(const HandShakeDesc& peer_desc,
                                        HandShakeDesc& local_desc) {
    auto local_nic_name = getNicNameFromNicPath(peer_desc.peer_nic_path);
    if (local_nic_name.empty()) return ERR_INVALID_ARGUMENT;

    // Find context by device name instead of using hca_list index, since
    // context_list_ only contains EFA devices and may have different
    // indexing than the full hca_list.
    std::shared_ptr<EfaContext> context;
    for (auto& entry : context_list_) {
        if (entry->deviceName() == local_nic_name) {
            context = entry;
            break;
        }
    }
    if (!context) return ERR_INVALID_ARGUMENT;

    auto endpoint = context->endpoint(peer_desc.local_nic_path);
    if (!endpoint) return ERR_ENDPOINT;
    return endpoint->setupConnectionsByPassive(peer_desc, local_desc);
}

// EFA devices come from libfabric, or from libibverbs if libfabric cannot be
// loaded (see Topology::discover). Both share the libibverbs that this process
// loaded first, so fi_info in another shell can list devices this process
// cannot see. Say which libraries this process uses.
static void logNoEfaDevices(const std::vector<std::string>& hca_list) {
    std::string devices;
    for (const auto& name : hca_list) {
        devices += (devices.empty() ? "" : ",") + name;
    }
    std::vector<EfaNic> nics;
    std::string error;
    if (listEfaNics(nics, &error) && !nics.empty()) {
        std::string names;
        for (const auto& nic : nics) {
            names += (names.empty() ? "" : ",") + nic.name;
        }
        LOG(ERROR)
            << "EfaTransport: no EFA devices selected. libfabric offers ["
            << names << "], but the device filter (MC_TE_FILTERS or "
            << "the configured device names) excludes them; other "
            << "devices: [" << devices << "]";
        return;
    }
    std::string verbs = loadedLibibverbsPath();
    LOG(ERROR) << "EfaTransport: no EFA devices found. Other devices: ["
               << devices << "]; libfabric: "
               << (error.empty() ? std::string("no EFA NICs")
                                 : "unavailable (" + error + ")")
               << "; libibverbs: " << (verbs.empty() ? "unknown" : verbs)
               << ". If fi_info lists EFA devices in another shell, that "
                  "shell uses a different libibverbs or provider set: install "
                  "the EFA verbs provider (libefa) for this libibverbs, or put "
                  "the libibverbs that libfabric uses first on "
                  "LD_LIBRARY_PATH.";
}

// libfabric does not expose the device's maximum MR size, so query it through
// libibverbs when the device is visible there. Otherwise assume the smallest
// limit measured on EFA devices (192 GiB on 0xefa2; 0xefa3 allows 384 GiB),
// so that large registrations are split rather than rejected. An explicit
// MC_MAX_MR_SIZE is kept.
static void clampMaxMrSize(const std::string& device_name) {
    constexpr uint64_t kSmallestEfaMaxMrSize = 192ull << 30;
    auto& config = globalConfig();
    uint64_t device_limit = 0;
    int num_devices = 0;
    struct ibv_device** dev_list = ibv_get_device_list(&num_devices);
    for (int i = 0; dev_list && i < num_devices; ++i) {
        if (device_name != ibv_get_device_name(dev_list[i])) continue;
        struct ibv_context* ctx = ibv_open_device(dev_list[i]);
        if (ctx) {
            struct ibv_device_attr attr;
            if (ibv_query_device(ctx, &attr) == 0) {
                device_limit = attr.max_mr_size;
            }
            ibv_close_device(ctx);
        }
        break;
    }
    if (dev_list) ibv_free_device_list(dev_list);

    if (device_limit == 0) {
        if (std::getenv("MC_MAX_MR_SIZE")) return;
        device_limit = kSmallestEfaMaxMrSize;
        LOG(WARNING) << "EfaTransport: cannot query max_mr_size of "
                     << device_name << " through libibverbs; assuming "
                     << device_limit
                     << " bytes. Set MC_MAX_MR_SIZE to override.";
    }
    if (config.max_mr_size > device_limit) {
        config.max_mr_size = device_limit;
        LOG(INFO) << "EfaTransport: Clamped max_mr_size to device limit: "
                  << config.max_mr_size;
    }
}

int EfaTransport::initializeEfaResources() {
    auto hca_list = local_topology_->getHcaList();

    // Filter for EFA devices (names typically start with "rdmap" on AWS)
    std::vector<std::string> efa_devices;
    std::vector<std::string> non_efa_devices;
    for (auto& device_name : hca_list) {
        if (device_name.find("rdmap") != std::string::npos ||
            device_name.find("efa") != std::string::npos) {
            efa_devices.push_back(device_name);
        } else {
            non_efa_devices.push_back(device_name);
        }
    }

    if (efa_devices.empty()) {
        logNoEfaDevices(hca_list);
        return ERR_DEVICE_NOT_FOUND;
    }

    for (auto& device_name : non_efa_devices) {
        LOG(INFO) << "EfaTransport: Skipping non-EFA device " << device_name;
    }

    for (auto& device_name : efa_devices) {
        auto context = std::make_shared<EfaContext>(*this, device_name);
        auto& config = globalConfig();
        int ret = context->construct(config.num_cq_per_ctx, config.max_cqe,
                                     config.max_ep_per_ctx);
        if (ret) {
            LOG(WARNING) << "EfaTransport: Disable device " << device_name;
        } else {
            context_list_.push_back(context);
            LOG(INFO) << "EfaTransport: Initialized EFA device " << device_name;
        }
    }
    if (context_list_.empty()) {
        LOG(ERROR) << "EfaTransport: none of the EFA devices could be opened";
        return ERR_DEVICE_NOT_FOUND;
    }

    // Number the topology over exactly the opened devices, so that a topology
    // index, a context_list_ index and an lkey/rkey index name the same NIC.
    // Working on a copy also leaves the topology that the engine shares with
    // other transports untouched.
    std::vector<std::string> opened;
    opened.reserve(context_list_.size());
    for (auto& context : context_list_) opened.push_back(context->deviceName());
    if (opened != hca_list) {
        auto indexed = std::make_shared<Topology>();
        int ret = indexTopologyOverDevices(*local_topology_, opened, *indexed);
        if (ret) {
            LOG(ERROR) << "EfaTransport: cannot index the topology over the "
                          "opened EFA devices";
            return ret;
        }
        std::unordered_map<std::string, std::shared_ptr<EfaContext>> by_name;
        for (auto& context : context_list_)
            by_name[context->deviceName()] = context;
        std::vector<std::shared_ptr<EfaContext>> ordered;
        ordered.reserve(context_list_.size());
        for (const auto& name : indexed->getHcaList()) {
            auto it = by_name.find(name);
            if (it != by_name.end()) ordered.push_back(it->second);
        }
        if (ordered.size() != context_list_.size()) {
            LOG(ERROR) << "EfaTransport: the topology lists " << ordered.size()
                       << " of the " << context_list_.size()
                       << " opened EFA devices";
            return ERR_DEVICE_NOT_FOUND;
        }
        context_list_ = std::move(ordered);
        local_topology_ = std::move(indexed);
        LOG(INFO) << "EfaTransport: indexed the topology over "
                  << context_list_.size() << " EFA devices (of "
                  << hca_list.size() << " listed)";
    }

    if (globalConfig().efa_nic_selection == EfaNicSelection::LOCAL) {
        std::vector<std::string> context_names;
        context_names.reserve(context_list_.size());
        for (auto& context : context_list_)
            context_names.push_back(context->deviceName());
        local_nic_map_ =
            buildLocalNicMap(local_topology_->getMatrix(), context_names);
        for (auto& entry : local_nic_map_) {
            std::string nic_list;
            for (size_t i = 0; i < entry.second.size(); ++i) {
                if (i > 0) nic_list += ",";
                nic_list += context_names[entry.second[i]];
            }
            LOG(INFO) << "EfaTransport: local NICs for " << entry.first << ": ["
                      << nic_list << "]";
        }
        if (local_nic_map_.empty()) {
            LOG(WARNING) << "EfaTransport: MC_EFA_NIC_SELECTION=local but the "
                            "topology reports no per-location preferred NICs; "
                            "every buffer will use all NICs as before";
        }
    }

    clampMaxMrSize(efa_devices[0]);

    return 0;
}

int EfaTransport::startHandshakeDaemon(std::string& local_server_name) {
    return metadata_->startHandshakeDaemon(
        std::bind(&EfaTransport::onSetupEfaConnections, this,
                  std::placeholders::_1, std::placeholders::_2),
        metadata_->localRpcMeta().rpc_port, metadata_->localRpcMeta().sockfd);
}

int EfaTransport::selectDevice(SegmentDesc* desc, uint64_t offset,
                               size_t length, std::string_view hint,
                               int& buffer_id, int& device_id, int retry_count,
                               bool require_remote_key) {
    if (desc == nullptr) return ERR_ADDRESS_NOT_REGISTERED;
    const auto& buffers = desc->buffers;
    for (buffer_id = 0; buffer_id < static_cast<int>(buffers.size());
         ++buffer_id) {
        const auto& buffer = buffers[buffer_id];
        // A peer's buffer must carry an rkey; a local one only an lkey (buffers
        // registered without remote_accessible publish no rkey).
        const auto& keys = require_remote_key ? buffer.rkey : buffer.lkey;

        if (offset < buffer.addr || length > buffer.length ||
            offset - buffer.addr > buffer.length - length) {
            continue;
        }

        // Try multiple attempts to find a device with valid MR registration.
        // With per-NIC partition, not all devices have all buffers registered,
        // so the key for an unassigned NIC is 0.
        // Topology::selectDevice() draws a random preferred HCA for try 0 and
        // returns entry (try - 1) of preferred + available for try > 0, so
        // num_devices + 1 attempts are needed for the deterministic part of the
        // walk to visit every entry, whatever retry_count it starts from.
        int num_devices = static_cast<int>(desc->devices.size());
        for (int attempt = 0; attempt <= num_devices; ++attempt) {
            int try_count = retry_count + attempt;
            device_id =
                hint.empty()
                    ? desc->topology.selectDevice(buffer.name, try_count)
                    : desc->topology.selectDevice(buffer.name, hint, try_count);
            if (device_id >= 0 &&
                static_cast<size_t>(device_id) < keys.size() &&
                keys[device_id] != 0) {
                return 0;
            }
            device_id = hint.empty() ? desc->topology.selectDevice(
                                           kWildcardLocation, try_count)
                                     : desc->topology.selectDevice(
                                           kWildcardLocation, hint, try_count);
            if (device_id >= 0 &&
                static_cast<size_t>(device_id) < keys.size() &&
                keys[device_id] != 0) {
                return 0;
            }
        }

        // The walk can still miss a keyed NIC: a hint that resolves to an HCA
        // pins every attempt to that HCA, and a topology that lists fewer HCAs
        // than the buffer has keys (or none for this location) never reaches
        // the rest. Under the disjoint per-NIC partition a chunk is registered
        // on a single NIC, so a miss fails a transfer that a registered NIC
        // could serve. Fall back to any NIC that holds a key for this buffer.
        const size_t num_keys = keys.size();
        for (size_t i = 0; i < num_keys; ++i) {
            const size_t candidate =
                (static_cast<size_t>(retry_count) + i) % num_keys;
            if (keys[candidate] != 0) {
                device_id = static_cast<int>(candidate);
                LOG_EVERY_N(WARNING, 1000)
                    << "selectDevice: topology walk found no keyed NIC for "
                       "buffer "
                    << buffer.name << " (hint '" << hint << "', retry_count "
                    << retry_count << "), falling back to device_id "
                    << device_id;
                return 0;
            }
        }
    }
    return ERR_ADDRESS_NOT_REGISTERED;
}

int EfaTransport::selectDevice(SegmentDesc* desc, uint64_t offset,
                               size_t length, int& buffer_id, int& device_id,
                               int retry_count, bool require_remote_key) {
    return selectDevice(desc, offset, length, "", buffer_id, device_id,
                        retry_count, require_remote_key);
}

}  // namespace mooncake
