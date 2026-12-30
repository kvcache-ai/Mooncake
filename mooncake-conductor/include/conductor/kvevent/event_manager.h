#pragma once

#include <atomic>
#include <chrono>
#include <compare>
#include <concepts>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <stop_token>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "conductor/common/types.h"
#include "conductor/kvevent/config.h"
#include "conductor/kvevent/engine_version.h"
#include "conductor/prefixindex/cache_layout.h"
#include "conductor/prefixindex/prefix_indexer.h"
#include "conductor/zmq/event_type.h"
#include "conductor/zmq/zmq_client.h"

// forward declaration to keep coro_http out of this header
// (ylt's `coro_http` is a namespace alias for cinatra)
namespace cinatra {
class coro_http_server;
}

// Forward declarations keeping coro_rpc out of this header. `coro_rpc_server`
// is an alias (`coro_rpc_server_base<config_t>`), not a class, so the real
// declarations from ylt/coro_rpc are mirrored here; redeclaring an alias with
// the same target is legal, and the full header stays confined to the .cpp.
namespace coro_rpc {
struct config_t;
template <typename server_config>
class coro_rpc_server_base;
using coro_rpc_server = coro_rpc_server_base<config_t>;
}  // namespace coro_rpc

namespace mooncake::conductor::kvevent {

class EventManager;
class ConductorService;

// KVEventHandler adapts the generic EventHandler interface for EventManager.
class KVEventHandler : public zmq::EventHandler {
   public:
    KVEventHandler(EventManager* manager, common::ServiceConfig svc,
                   prefixindex::SourceLayout layout = {});

    std::string HandleBatch(const zmq::DecodedBatch& batch,
                            const zmq::MessageMetadata& metadata) override;

    // The source cannot be recovered to a gap-free sequence, so everything it
    // contributed is retracted: the handler stops admitting batches and
    // invalidates its index entries until a full resynchronization arrives.
    void OnSourceStale(const std::string& cache_pool_key,
                       const zmq::MessageMetadata& metadata,
                       const std::string& reason) override;

    void MarkUnavailable();

    // Waits for callbacks admitted before MarkUnavailable() to finish. Must be
    // called without EventManager::mu_ held.
    void WaitForIdle();

    // Called only after the subscriber has stopped and joined.
    std::string InvalidateEndpoint();

   private:
    friend class KVEventHandlerTestPeer;

    struct PoolObjectKey {
        std::string source_endpoint;
        std::string backend_id;
        std::string tenant_id;
        std::string object_key;
        prefixindex::StorageTier tier = prefixindex::StorageTier::kCpuShare;

        auto operator<=>(const PoolObjectKey&) const = default;
    };

    struct PoolObjectBinding {
        prefixindex::ContextKey context;
        prefixindex::ProjectedPrefix prefix;
        std::string connector_block_hash;
        prefixindex::SharedObjectOwner owner;
        std::string tenant_id;
        std::string group_id;
        // One logical SGLang hash may have several physical Mooncake
        // objects, such as separate key and value components.
        std::set<std::string> physical_components;
    };

    std::string HandleVllmBatch(const zmq::VllmEventBatch& batch,
                                const zmq::MessageMetadata& metadata);
    std::string HandleMooncakeBatch(const zmq::MooncakeEventBatch& batch,
                                    const zmq::MessageMetadata& metadata);
    std::string HandleSglangBatch(const zmq::SglangEventBatch& batch,
                                  const zmq::MessageMetadata& metadata);
    std::string HandleVllmStored(const zmq::VllmStoredEvent& event,
                                 const zmq::MessageMetadata& metadata);
    std::string HandleVllmRemoved(const zmq::VllmRemovedEvent& event,
                                  const zmq::MessageMetadata& metadata);
    std::string HandleVllmCleared(const zmq::MessageMetadata& metadata);
    std::string HandleMooncakeStored(const zmq::MooncakeStoredEvent& event,
                                     const zmq::MessageMetadata& metadata);
    std::string HandleMooncakeRemoved(const zmq::MooncakeRemovedEvent& event,
                                      const zmq::MessageMetadata& metadata);
    std::string HandleSglangMooncakeStored(
        const zmq::MooncakeStoredEvent& event,
        const zmq::MessageMetadata& metadata);
    std::string HandleSglangMooncakeRemoved(
        const zmq::MooncakeRemovedEvent& event,
        const zmq::MessageMetadata& metadata);
    std::string HandleMooncakeCleared(const zmq::MooncakeClearedEvent& event,
                                      const zmq::MessageMetadata& metadata);
    std::string HandleSglangStored(const zmq::SglangStoredEvent& event,
                                   const zmq::MessageMetadata& metadata);
    std::string HandleSglangRemoved(const zmq::SglangRemovedEvent& event,
                                    const zmq::MessageMetadata& metadata);
    std::string HandleSglangCleared(const zmq::MessageMetadata& metadata);
    std::string ClearMooncakeBindings(
        const std::optional<std::string>& backend_id,
        const std::optional<std::string>& tenant_id);

    std::string HandleGroupedVllmStored(const zmq::VllmStoredEvent& event);
    std::string HandleGroupedVllmRemoved(const zmq::VllmRemovedEvent& event);
    std::string HandleGroupedSglangStored(const zmq::SglangStoredEvent& event);
    std::string HandleGroupedSglangRemoved(
        const zmq::SglangRemovedEvent& event);
    std::string HandleGroupedMooncakeStored(
        const zmq::MooncakeStoredEvent& event);
    std::string HandleGroupedMooncakeRemoved(
        const zmq::MooncakeRemovedEvent& event);
    std::string HandleGroupedMooncakeStoredForContext(
        const prefixindex::ContextKey& context,
        const prefixindex::SourceLayout& layout,
        const zmq::MooncakeStoredEvent& event);
    std::string HandleGroupedMooncakeRemovedForContext(
        const prefixindex::ContextKey& context,
        const prefixindex::SourceLayout& layout,
        const zmq::MooncakeRemovedEvent& event);

    // Pull-on-version refresh for engine handlers (2 acquire loads on steady
    // state, zero locks when layout_version matches).
    void SyncEngineContextLayout();
    bool ObserveSingleVllmStored(const zmq::VllmStoredEvent& event);
    void PurgePoolBindingsForContextLocked(
        const prefixindex::ContextKey& context);
    void RecordHybridContextRouteLocked(const prefixindex::ContextKey& context,
                                        const std::string& physical_model,
                                        const std::string& namespace_prefix);

    bool BeginDispatch();
    void EndDispatch();

    class DispatchLease {
       public:
        explicit DispatchLease(KVEventHandler* handler) : handler_(handler) {}
        ~DispatchLease() { handler_->EndDispatch(); }
        DispatchLease(const DispatchLease&) = delete;
        DispatchLease& operator=(const DispatchLease&) = delete;

       private:
        KVEventHandler* handler_;
    };

    EventManager* manager_;
    common::ServiceConfig service_;
    std::weak_ptr<prefixindex::ContextState> cached_state_;
    uint64_t local_layout_version_ = 0;
    bool local_is_hybrid_ = false;
    prefixindex::SourceLayout local_layout_;
    bool explicit_layout_ = false;
    std::mutex lifecycle_mu_;
    std::condition_variable lifecycle_cv_;
    bool available_ = true;
    size_t in_flight_ = 0;
    // Protects pool_bindings_ and O(contexts) reverse routing tables for
    // Mooncake handlers (Level 4 in lock hierarchy; never call back into
    // EventManager::mu_ or hold while calling PrefixCacheTable).
    std::mutex bindings_mu_;
    std::map<PoolObjectKey, PoolObjectBinding> pool_bindings_;
    std::unordered_set<prefixindex::ContextKey> touched_hybrid_contexts_;
    std::unordered_set<prefixindex::ContextKey> all_touched_contexts_;
    std::map<std::pair<std::string, std::string>,
             std::unordered_set<prefixindex::ContextKey>>
        hybrid_remove_routes_;
};

std::string MakeServiceKey(const std::string& instance_id,
                           const std::string& tenant_id, int dp_rank);

class EventManager {
   public:
    // max_blocks_per_context caps the prefix entries kept per index context;
    // zero disables capacity eviction.
    EventManager(
        std::vector<common::ServiceConfig> services, int http_server_port,
        int rpc_server_port = 0,
        size_t max_blocks_per_context = prefixindex::kDefaultMaxBlocks,
        ConductorRuntimeOptions runtime_options = {});
    ~EventManager();
    EventManager(const EventManager&) = delete;
    EventManager& operator=(const EventManager&) = delete;

    // Subscribes to all statically configured services concurrently.
    // Individual failures are logged, not returned; Start
    // never fails as a whole.
    void Start(const EngineVersionSnapshot& versions = {});

    // Full probe snapshot overload (vLLM /version + /metrics, SGLang
    // /server_info, plus normalized_base_url for cold-start async retry).
    // Constrained template avoids braced-init-list ambiguity with the
    // EngineVersionSnapshot overload above.
    template <typename Snapshot>
        requires std::same_as<Snapshot, EngineProbeSnapshot>
    void Start(const Snapshot& probes) {
        StartWithProbes(probes);
    }

    // Internal metadata, intentionally excluded from the HTTP/RPC service
    // descriptors. Dynamic registrations without a probe use the defaults.
    std::optional<EngineVersionInfo> GetEngineVersion(
        const std::string& instance_id, const std::string& tenant_id,
        int dp_rank);

    // Stops all ZMQ clients, async probe retries, and HTTP/RPC servers.
    // Idempotent.
    void Stop();

    // Starts the HTTP server on the configured port. Returns false when
    // the port cannot be bound.
    bool StartHTTPServer();

    // Starts the coro_rpc server on the configured port, sharing the same
    // ConductorService as the HTTP channel. rpc_server_port==0 disables the
    // channel: the call is a no-op and returns true.
    bool StartRPCServer();

    // Actual bound RPC port; 0 when the RPC server is not running.
    uint16_t RpcPort() const;

    prefixindex::PrefixCacheTable* GetIndexer() { return &indexer_; }

    ConductorService& GetService() { return *service_; }

    const ConductorRuntimeOptions& RuntimeOptions() const {
        return runtime_options_;
    }

    // True once Stop() has begun. Lock-free acquire load on an isolated cache
    // line so hot-path Query() and HandleBatch() checks never contend on mu_.
    bool IsStopped();

   private:
    friend class KVEventHandler;
    friend class EventManagerTestPeer;
    friend class ConductorService;

    struct ProbeRetryTask {
        std::string svc_key;
        uint64_t epoch = 0;
        common::ServiceConfig service;
        std::string base_url;
        std::chrono::steady_clock::time_point next_attempt;
        size_t attempt_index = 0;
    };

    void StartWithProbes(const EngineProbeSnapshot& probes);

    // Requires mu_ held (exclusive). Returns {is_new, error}: is_new is
    // false for duplicates (idempotent registration).
    std::pair<bool, std::string> SubscribeToService(
        const common::ServiceConfig& svc,
        const EngineProbeInfo* probe = nullptr);

    // Must be called WITHOUT mu_ held; stops the ZMQ client outside the
    // manager lock (see deadlock note in the implementation).
    std::pair<bool, std::string> UnsubscribeFromService(
        const std::string& instance_id, const std::string& tenant_id,
        int dp_rank);

    void ScheduleProbeRetryLocked(const std::string& svc_key, uint64_t epoch,
                                  const common::ServiceConfig& svc,
                                  std::string base_url);
    void CancelProbeRetriesLocked(const std::string& svc_key);
    void ProbeRetryLoop(std::stop_token stoken);
    void ApplyAsyncProbeSuccess(const ProbeRetryTask& task,
                                const EngineProbeInfo& result);
    void ApplyAsyncProbeExhausted(const ProbeRetryTask& task);

    void RegisterHttpHandlers();

    prefixindex::PrefixCacheTable indexer_;
    std::vector<common::ServiceConfig> services_;
    int http_server_port_;
    int rpc_server_port_;
    ConductorRuntimeOptions runtime_options_;

    // Concurrent-map fields, guarded by mu_ alongside services_.
    std::unordered_map<std::string, std::shared_ptr<zmq::ZMQClient>>
        subscribers_;
    std::unordered_map<std::string, std::shared_ptr<KVEventHandler>> handlers_;
    std::unordered_map<std::string, std::string> active_endpoints_;
    std::map<std::string, common::ServiceConfig> active_configs_;
    std::map<std::string, EngineVersionInfo> engine_versions_;
    std::unordered_map<std::string, uint64_t> active_epochs_;
    uint64_t next_registration_epoch_ = 0;
    std::set<std::string> unregistering_;
    std::set<std::string> cleanup_quarantined_;

    // Written once (under unique_lock(mu_)) in Stop(); read lock-free via
    // IsStopped() on every /query and HandleBatch. Kept on its own 64-byte
    // cache line separate from mu_ to prevent false sharing across worker
    // threads.
    alignas(64) std::atomic<bool> stopped_{false};
    alignas(64) std::shared_mutex mu_;
    bool stop_complete_ = false;
    std::condition_variable_any stop_cv_;

    // Cold-start async HTTP probe retry state. Lock order: mu_ -> probe_mu_.
    // ProbeRetryLoop never holds probe_mu_ while probing or locking mu_.
    std::vector<std::chrono::milliseconds> probe_retry_delays_{
        std::chrono::seconds(2), std::chrono::seconds(4),
        std::chrono::seconds(8), std::chrono::seconds(16)};
    std::chrono::milliseconds probe_retry_timeout_{std::chrono::seconds(1)};
    std::mutex probe_mu_;
    std::condition_variable_any probe_cv_;
    bool probe_stopping_ = false;
    std::vector<ProbeRetryTask> pending_probes_;
    std::jthread probe_thread_;

    std::unique_ptr<cinatra::coro_http_server> http_server_;
    std::unique_ptr<coro_rpc::coro_rpc_server> rpc_server_;
    std::unique_ptr<ConductorService> service_;
};

}  // namespace mooncake::conductor::kvevent
