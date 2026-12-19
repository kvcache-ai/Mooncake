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

// Shared test-only friend accessors for exercising RdmaTransport/RdmaContext
// without a real RDMA device. Include this instead of redeclaring
// RdmaTransportTestPeer/RdmaContextTestPeer in individual test files.

#ifndef MOONCAKE_TESTS_RDMA_TEST_PEERS_H
#define MOONCAKE_TESTS_RDMA_TEST_PEERS_H

#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include "transfer_metadata.h"
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_transport.h"

namespace mooncake {

class RdmaTransportTestPeer {
   public:
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
    static void recordCongestionMode(RdmaTransport &transport,
                                     adaptive_congestion_control::Mode mode) {
        transport.recordClassicCongestionControlMode(mode);
    }
#endif

    static void bindMetadata(RdmaTransport &transport,
                             std::shared_ptr<TransferMetadata> metadata,
                             std::string local_server_name) {
        transport.metadata_ = std::move(metadata);
        transport.local_server_name_ = std::move(local_server_name);
    }

    // Registers a (possibly bare, unconstructed) RdmaContext as one of the
    // transport's local devices, bypassing initializeRdmaResources().
    static void addContext(RdmaTransport &transport,
                           std::shared_ptr<RdmaContext> context) {
        transport.context_list_.push_back(std::move(context));
    }

    static void bindTopology(RdmaTransport &transport,
                             std::shared_ptr<Topology> topology) {
        transport.local_topology_ = std::move(topology);
    }

    // Drives the device-initialization loop directly so tests can assert on
    // the resulting context_list_ layout without a full install().
    static int initializeResources(RdmaTransport &transport) {
        return transport.initializeRdmaResources();
    }

    // Pending-cleanup state left behind by a failed unregister. An address is
    // in at most one of the two.
    static bool hasPendingDereg(RdmaTransport &transport, uint64_t addr) {
        std::lock_guard<std::mutex> lock(transport.pending_cleanup_mutex_);
        return transport.pending_dereg_.contains(addr);
    }

    static bool hasPendingRepublish(RdmaTransport &transport, uint64_t addr) {
        std::lock_guard<std::mutex> lock(transport.pending_cleanup_mutex_);
        return transport.pending_republish_.contains(addr);
    }

    // A widened hugetlb registration's MR base, if the caller address is
    // aliased; std::nullopt for a registration that succeeded over the range
    // the caller passed.
    static std::optional<uint64_t> widenAliasBase(RdmaTransport &transport,
                                                  uint64_t addr) {
        std::lock_guard<std::mutex> lock(transport.hugetlb_registry_mutex_);
        auto it = transport.hugepage_widen_aliases_.find(addr);
        if (it == transport.hugepage_widen_aliases_.end()) return std::nullopt;
        return it->second;
    }

    static bool isHugepageClaimed(RdmaTransport &transport, uint64_t base) {
        std::lock_guard<std::mutex> lock(transport.hugetlb_registry_mutex_);
        return transport.hugetlb_registered_regions_.contains(base);
    }

    static void addRegistrationLease(RdmaTransport &transport, void *addr,
                                     size_t length) {
        transport.registration_leases_.add(reinterpret_cast<uint64_t>(addr),
                                           length);
    }

    static int leaseInflight(RdmaTransport &transport, void *addr) {
        return transport.registration_leases_.inflightForTest(
            reinterpret_cast<uint64_t>(addr));
    }

    static bool leaseDraining(RdmaTransport &transport, void *addr) {
        return transport.registration_leases_.drainingForTest(
            reinterpret_cast<uint64_t>(addr));
    }

    static int drainRegistrationLease(RdmaTransport &transport, void *addr,
                                      int64_t timeout_ms) {
        return transport.registration_leases_.drain(
            reinterpret_cast<uint64_t>(addr), timeout_ms);
    }

    static void forgetRegistrationLease(RdmaTransport &transport, void *addr) {
        transport.registration_leases_.forget(reinterpret_cast<uint64_t>(addr));
    }

    static bool acquireSliceLease(RdmaTransport &transport,
                                  Transport::Slice *slice) {
        return transport.acquireSliceRegistrationLease(slice);
    }
};

class RdmaContextTestPeer {
   public:
    static void setTransferWorkerCount(RdmaContext &context, int count) {
        context.transfer_worker_count_ = count;
    }

    static void bindWorkerPool(RdmaContext &context,
                               std::shared_ptr<WorkerPool> pool) {
        context.worker_pool_ = std::move(pool);
    }

    static void bindProtectionDomain(RdmaContext &context, ibv_pd *pd) {
        context.pd_ = pd;
    }

    static bool hasEndpointStore(const RdmaContext &context) {
        return context.endpoint_store_ != nullptr;
    }

    static void bindEndpointStore(RdmaContext &context,
                                  std::shared_ptr<EndpointStore> store) {
        context.endpoint_store_ = std::move(store);
    }

    static void enablePeerGidRecovery(RdmaContext &context) {
        context.peer_auto_gid_states_.configure(2, true);
    }

    static void seedAutoGidState(RdmaContext &context, ibv_context *verbs_ctx,
                                 uint8_t port, uint32_t lid, const ibv_gid &gid,
                                 int gid_index) {
        context.context_ = verbs_ctx;
        context.port_ = port;
        context.lid_ = lid;
        context.gid_ = gid;
        context.gid_index_ = gid_index;
        context.auto_gid_selection_enabled_ = true;
    }

    static void disableContextForTeardown(RdmaContext &context) {
        context.context_ = nullptr;
    }

    // Inserts a synthetic memory region (typically backed by a fake ibv_mr)
    // so deregistration paths can be exercised without RDMA hardware.
    static void seedMemoryRegion(RdmaContext &context, void *addr,
                                 size_t length, ibv_mr *mr) {
        RWSpinlock::WriteGuard guard(context.memory_regions_lock_);
        context.memory_region_map_[reinterpret_cast<uintptr_t>(addr)] =
            MemoryRegionMeta{addr, length, mr};
    }

    static bool hasMemoryRegion(RdmaContext &context, void *addr) {
        RWSpinlock::ReadGuard guard(context.memory_regions_lock_);
        return context.findMemoryRegionContaining(reinterpret_cast<uintptr_t>(
                   addr)) != context.memory_region_map_.end();
    }
};

}  // namespace mooncake

#endif  // MOONCAKE_TESTS_RDMA_TEST_PEERS_H
