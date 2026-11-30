#include "ssd_prefetcher.h"

#include <algorithm>
#include <chrono>
#include <optional>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include <glog/logging.h>

#include "client_buffer.h"
#include "client_service.h"
#include "file_storage.h"
#include "pyclient.h"
#include "replica.h"
#include "tenant_id.h"

namespace mooncake {

namespace {

// Metadata queries are batched in chunks so one exist probe over many keys
// costs ceil(n / 128) RPCs, and register+promote starts per chunk
// (pipelined) instead of after all metadata is back.
constexpr size_t kPrefetchMetadataChunkSize = 128;

struct SsdPrefetchRoute {
    int64_t local_disk_size{0};
    std::string holder_endpoint;
    std::string storage_key;
};

// Delegated keys may carry a foreign tenant; scope them in the dedup table
// so they cannot collide with same-named local keys. Keys in the holder's
// own tenant keep the raw form, so single-tenant behavior is unchanged.
std::string ScopeTenantKey(const std::string& own_tenant,
                           const std::string& tenant, const std::string& key) {
    return tenant == own_tenant ? key : TenantId(tenant).MakeScopedKey(key);
}

// A key is prefetchable when it has a COMPLETE LOCAL_DISK replica (data
// readable) and no MEMORY replica at all (a PROCESSING memory replica means
// someone is already promoting/writing it).
std::optional<SsdPrefetchRoute> ClassifySsdPrefetchRoute(
    const std::vector<Replica::Descriptor>& replicas,
    const std::string& local_rpc_addr = "",
    std::optional<UUID> local_client_id = std::nullopt) {
    bool has_memory = false;
    SsdPrefetchRoute route;
    bool has_local_disk = false;
    bool matched_local_holder = false;
    bool matched_local_client = false;
    for (const auto& replica : replicas) {
        if (replica.is_memory_replica()) {
            has_memory = true;
            break;
        }
        if (replica.is_local_disk_replica() &&
            replica.status == ReplicaStatus::COMPLETE) {
            const auto& disk = replica.get_local_disk_descriptor();
            const bool is_local_client = local_client_id.has_value() &&
                                         disk.client_id == *local_client_id;
            const bool is_local_holder =
                is_local_client ||
                (!local_rpc_addr.empty() &&
                 (disk.transport_endpoint.empty() ||
                  disk.transport_endpoint == local_rpc_addr));
            const bool prefer =
                !has_local_disk || (!matched_local_client && is_local_client) ||
                (!matched_local_holder && is_local_holder) ||
                (!matched_local_holder && route.holder_endpoint.empty() &&
                 !disk.transport_endpoint.empty());
            if (prefer) {
                has_local_disk = true;
                matched_local_holder = is_local_holder;
                matched_local_client = is_local_client;
                route.local_disk_size =
                    static_cast<int64_t>(calculate_total_size(replica));
                route.holder_endpoint = disk.transport_endpoint;
                route.storage_key = disk.storage_key.value_or("");
            }
        }
    }
    if (has_memory || !has_local_disk || route.local_disk_size <= 0) {
        return std::nullopt;
    }
    return route;
}

// Register a promotion task per key on the master (this node is the holder),
// then run the shared promotion execution chain. PROMOTION_ALREADY_EXISTS is
// the normal "already resident / already in flight" outcome: skip quietly.
//
// Registration and execution are interleaved per key (not register-all-then-
// promote-all) so that DRAM pressure stops the batch after a single doomed
// round-trip: a pre-registered batch would burn a register + alloc + notify
// triple for every remaining key before the cooldown could engage, and leave
// registered-but-never-executed tasks behind on the master. Keys past the
// stop point were never registered, so there is nothing to release.
void RegisterAndPromote(Client& client, FileStorage& file_storage,
                        const std::shared_ptr<PrefetchThrottle>& throttle,
                        const std::vector<std::string>& keys,
                        const std::vector<int64_t>& sizes,
                        const std::string& tenant_id) {
    const std::string own_tenant = client.tenant_id();
    auto on_key_done = [throttle, own_tenant, tenant_id](const std::string& key,
                                                         bool success) {
        if (!throttle) {
            return;
        }
        const std::string scoped = ScopeTenantKey(own_tenant, tenant_id, key);
        if (success) {
            throttle->markCompleted(scoped);
        } else {
            throttle->markFailed(scoped);
        }
    };
    for (size_t i = 0; i < keys.size(); ++i) {
        auto register_result = client.RegisterPrefetchTask(keys[i], tenant_id);
        if (!register_result) {
            if (register_result.error() !=
                ErrorCode::PROMOTION_ALREADY_EXISTS) {
                VLOG(1) << "SSD prefetch: RegisterPrefetchTask failed for key="
                        << keys[i] << ", error=" << register_result.error();
                if (throttle) {
                    throttle->markFailed(
                        ScopeTenantKey(own_tenant, tenant_id, keys[i]));
                }
            }
            continue;
        }
        if (throttle) {
            throttle->markInFlight(
                ScopeTenantKey(own_tenant, tenant_id, keys[i]));
        }
        bool dram_pressure = false;
        auto prefetch_res = file_storage.PrefetchKeys(
            {keys[i]}, {sizes[i]}, &dram_pressure, on_key_done, tenant_id);
        if (!prefetch_res) {
            LOG(WARNING) << "SSD prefetch: PrefetchKeys failed for key="
                         << keys[i] << ", error=" << prefetch_res.error();
        }
        if (dram_pressure) {
            // DRAM saturated: back off so eviction/offload can reclaim
            // memory instead of competing with promotion. Keys after this
            // one were never registered on the master.
            if (throttle) {
                throttle->enterCooldown();
            }
            LOG(INFO) << "SSD prefetch: DRAM saturated, backing off "
                         "(ssd_prefetch_cooldown_sec)";
            break;
        }
    }
}

}  // namespace

std::optional<SsdPrefetcher::RouteForTest> SsdPrefetcher::ClassifyRouteForTest(
    const std::vector<Replica::Descriptor>& replicas,
    const std::string& local_rpc_addr, std::optional<UUID> local_client_id) {
    auto route =
        ClassifySsdPrefetchRoute(replicas, local_rpc_addr, local_client_id);
    if (!route) {
        return std::nullopt;
    }
    return RouteForTest{route->local_disk_size,
                        std::move(route->holder_endpoint),
                        std::move(route->storage_key)};
}

void SsdPrefetcher::Init(std::weak_ptr<Client> client,
                         std::weak_ptr<FileStorage> file_storage,
                         std::weak_ptr<ClientRequester> client_requester,
                         std::string local_rpc_addr) {
    client_ = std::move(client);
    file_storage_ = std::move(file_storage);
    client_requester_ = std::move(client_requester);
    local_rpc_addr_ = std::move(local_rpc_addr);
    prefetch_pool_ = std::make_unique<ThreadPool>(kPrefetchThreadPoolSize);
    initialized_.store(true);
    LOG(INFO) << "SSD prefetch runtime: pool_size=" << kPrefetchThreadPoolSize;
}

void SsdPrefetcher::Shutdown() {
    // Stop accepting new work first; TriggerPrefetch checks initialized_.
    if (!initialized_.exchange(false)) {
        return;  // never initialized, or already shut down
    }
    // Hand the pool out under the submit lock so a racing SubmitJob sees
    // prefetch_pool_ == nullptr and drops instead of touching a draining
    // pool. stop() runs queued and in-flight jobs to completion and joins
    // the workers; a job blocked on an RPC finishes when the RPC returns
    // (client RPCs carry timeouts), while the master connection is still up
    // because teardown calls this before resetting the client.
    std::unique_ptr<ThreadPool> pool;
    {
        std::lock_guard<std::mutex> lock(submit_mutex_);
        pool = std::move(prefetch_pool_);
    }
    if (pool) {
        pool->stop();
    }
}

void SsdPrefetcher::SubmitJob(std::function<void()> job) {
    std::lock_guard<std::mutex> lock(submit_mutex_);
    if (!prefetch_pool_) {
        VLOG(1) << "SSD prefetch: pool unavailable, dropping job";
        return;
    }
    auto gate = job_gate_for_test_;
    try {
        prefetch_pool_->enqueue([gate, job = std::move(job)]() mutable {
            if (gate) {
                gate->arrived.count_down();
                gate->release.wait();
            }
            job();
        });
    } catch (const std::exception& e) {
        // Pool stopped (shutdown in progress): drop the best-effort job.
        VLOG(1) << "SSD prefetch: pool enqueue failed (" << e.what()
                << "), dropping job";
    }
}

void SsdPrefetcher::TriggerPrefetch(const std::vector<std::string>& keys,
                                    bool ignore_cooldown) {
    if (!initialized_.load() || keys.empty()) {
        return;
    }
    auto throttle = throttle_;
    if (!ignore_cooldown && throttle->inCooldown()) {
        VLOG(1) << "SSD prefetch: skipped (memory-pressure cooldown)";
        return;
    }
    auto client = client_.lock();
    auto file_storage = file_storage_.lock();
    auto client_requester = client_requester_.lock();
    if (!client) {
        return;
    }

    // Coarse dedup at trigger time, for local AND remote-holder keys alike:
    // keys seen within the TTL never reach the pool or the network. The
    // exist path only knows "exists", not the replica tier, so keys that
    // turn out DRAM-resident still occupy a TTL slot; that is the accepted
    // price for keeping hot probes RPC-free. The async job re-classifies
    // precisely and marks those keys kAlreadyResident.
    auto reserved = throttle->reserve(keys);
    if (reserved.empty()) {
        return;
    }

    const std::string local_rpc_addr = local_rpc_addr_;
    SubmitJob([client = std::move(client),
               file_storage = std::move(file_storage),
               client_requester = std::move(client_requester), throttle,
               local_rpc_addr, keys = std::move(reserved)]() {
        std::unordered_map<std::string, std::vector<std::string>> remote_keys;
        std::unordered_map<std::string, std::vector<int64_t>> remote_sizes;

        for (size_t offset = 0; offset < keys.size();
             offset += kPrefetchMetadataChunkSize) {
            const size_t end =
                std::min(offset + kPrefetchMetadataChunkSize, keys.size());
            std::vector<std::string> chunk(keys.begin() + offset,
                                           keys.begin() + end);
            auto batch_results = client->BatchQueryReadOnly(chunk);
            if (batch_results.size() != chunk.size()) {
                LOG(WARNING)
                    << "SSD prefetch: BatchQueryReadOnly size "
                       "mismatch, expected "
                    << chunk.size() << ", got " << batch_results.size();
                continue;
            }

            std::vector<std::string> local_keys;
            std::vector<int64_t> local_sizes;
            for (size_t i = 0; i < chunk.size(); ++i) {
                if (!batch_results[i]) {
                    VLOG(1)
                        << "SSD prefetch: metadata query failed for key="
                        << chunk[i] << ", error=" << batch_results[i].error();
                    throttle->markFailed(chunk[i]);
                    continue;
                }
                auto route = ClassifySsdPrefetchRoute(
                    batch_results[i].value().replicas,
                    file_storage ? local_rpc_addr : std::string{},
                    file_storage ? std::optional<UUID>(client->getClientId())
                                 : std::nullopt);
                if (!route) {
                    throttle->markAlreadyResident(chunk[i]);
                    continue;
                }
                if (file_storage &&
                    (route->holder_endpoint.empty() ||
                     route->holder_endpoint == local_rpc_addr)) {
                    // Only the process that actually has the SSD object may
                    // RegisterPrefetchTask. EngineCore (segment=0) otherwise
                    // leaves a PROCESSING MEMORY replica that get() waits on
                    // for the full per-key budget.
                    const std::string& lookup_key = !route->storage_key.empty()
                                                        ? route->storage_key
                                                        : chunk[i];
                    std::optional<int64_t> local_size;
                    if (file_storage) {
                        local_size =
                            file_storage->LookupLocalObjectSize(lookup_key);
                    }
                    if (local_size && *local_size > 0) {
                        local_keys.push_back(chunk[i]);
                        local_sizes.push_back(*local_size);
                    } else {
                        throttle->markFailed(chunk[i]);
                    }
                } else if (!route->holder_endpoint.empty()) {
                    remote_keys[route->holder_endpoint].push_back(chunk[i]);
                    remote_sizes[route->holder_endpoint].push_back(
                        route->local_disk_size);
                    // The holder tracks in-flight state in its own process;
                    // mark delegated so the requester neither waits on the
                    // key nor re-delegates it before the dedup TTL expires.
                    throttle->markDelegated(chunk[i]);
                } else {
                    throttle->markFailed(chunk[i]);
                }
            }

            if (file_storage && !local_keys.empty()) {
                RegisterAndPromote(*client, *file_storage, throttle, local_keys,
                                   local_sizes, client->tenant_id());
            }
        }

        // Remote branch: delegate each holder's keys via RPC. The holder
        // registers the promotion task with its own client_id, so the
        // master's holder check passes. Best-effort: old peers reject the
        // RPC and the keys simply stay SSD-only.
        if (client_requester) {
            for (auto& [endpoint, group_keys] : remote_keys) {
                VLOG(1) << "SSD prefetch: delegating " << group_keys.size()
                        << " key(s) to remote holder " << endpoint;
                // The keys' tenant travels with the delegation: a shared
                // SSD holder stores objects from other tenants and must
                // look up / register / promote under the object's own
                // tenant. The holder's client_id still proves ownership.
                client_requester->prefetch_offload_object(
                    endpoint, group_keys, remote_sizes[endpoint],
                    client->tenant_id());
            }
        }
    });
}

void SsdPrefetcher::RunLocalPrefetch(const std::vector<std::string>& keys,
                                     const std::vector<int64_t>& sizes,
                                     const std::string& tenant_id) {
    if (!initialized_.load() || keys.empty()) {
        return;
    }
    auto throttle = throttle_;
    if (throttle->inCooldown()) {
        VLOG(1) << "SSD prefetch: skipped (memory-pressure cooldown)";
        return;
    }
    auto client = client_.lock();
    auto file_storage = file_storage_.lock();
    if (!client || !file_storage) {
        return;
    }

    // sizes from the remote caller are a hint only; the local object map is
    // authoritative (LookupLocalObjectSize inside the job).
    (void)sizes;
    const std::string own_tenant = client->tenant_id();
    std::vector<std::string> scoped_keys;
    scoped_keys.reserve(keys.size());
    for (const auto& key : keys) {
        scoped_keys.push_back(ScopeTenantKey(own_tenant, tenant_id, key));
    }
    auto reserved = throttle->reserve(scoped_keys);
    if (reserved.empty()) {
        return;
    }
    // Pair accepted scoped keys back with their raw forms for the downstream
    // lookup/register/promote calls (master RPCs take key + tenant separately).
    const std::unordered_set<std::string> accepted(reserved.begin(),
                                                   reserved.end());
    std::vector<std::string> raw_keys;
    raw_keys.reserve(reserved.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (accepted.count(scoped_keys[i])) {
            raw_keys.push_back(keys[i]);
        }
    }
    SubmitJob([client = std::move(client),
               file_storage = std::move(file_storage), throttle, own_tenant,
               tenant_id, keys = std::move(raw_keys)]() {
        for (size_t offset = 0; offset < keys.size();
             offset += kPrefetchMetadataChunkSize) {
            const size_t end =
                std::min(offset + kPrefetchMetadataChunkSize, keys.size());
            std::vector<std::string> chunk(keys.begin() + offset,
                                           keys.begin() + end);
            auto batch_results = client->BatchQueryReadOnly(chunk, tenant_id);
            if (batch_results.size() != chunk.size()) {
                LOG(WARNING)
                    << "SSD prefetch: delegated BatchQueryReadOnly size "
                       "mismatch, expected "
                    << chunk.size() << ", got " << batch_results.size();
                for (const auto& key : chunk) {
                    throttle->markFailed(
                        ScopeTenantKey(own_tenant, tenant_id, key));
                }
                continue;
            }

            std::vector<std::string> local_keys;
            std::vector<int64_t> local_sizes;
            local_keys.reserve(chunk.size());
            local_sizes.reserve(chunk.size());
            for (size_t i = 0; i < chunk.size(); ++i) {
                const auto& key = chunk[i];
                const std::string scoped =
                    ScopeTenantKey(own_tenant, tenant_id, key);
                if (!batch_results[i]) {
                    throttle->markFailed(scoped);
                    continue;
                }
                bool has_memory = false;
                bool found_local_disk = false;
                std::string raw_storage_key;
                for (const auto& replica : batch_results[i].value().replicas) {
                    if (replica.is_memory_replica()) {
                        has_memory = true;
                        break;
                    }
                    if (!found_local_disk && replica.is_local_disk_replica() &&
                        replica.status == ReplicaStatus::COMPLETE &&
                        replica.get_local_disk_descriptor().client_id ==
                            client->getClientId()) {
                        found_local_disk = true;
                        raw_storage_key = replica.get_local_disk_descriptor()
                                              .storage_key.value_or("");
                    }
                }
                if (has_memory) {
                    throttle->markAlreadyResident(scoped);
                    continue;
                }
                if (!found_local_disk) {
                    throttle->markFailed(scoped);
                    continue;
                }
                const std::string& lookup_key =
                    !raw_storage_key.empty() ? raw_storage_key : key;
                auto local_size =
                    file_storage->LookupLocalObjectSize(lookup_key, tenant_id);
                if (!local_size || *local_size <= 0) {
                    VLOG(1) << "SSD prefetch: skip remote key=" << key
                            << " (not in local object map)";
                    throttle->markFailed(scoped);
                    continue;
                }
                local_keys.push_back(key);
                local_sizes.push_back(*local_size);
            }
            if (!local_keys.empty()) {
                RegisterAndPromote(*client, *file_storage, throttle, local_keys,
                                   local_sizes, tenant_id);
            }
        }
    });
}
}  // namespace mooncake
