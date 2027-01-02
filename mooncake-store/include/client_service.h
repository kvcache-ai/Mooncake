#pragma once

#include "cold_write.h"

#include <atomic>
#include <boost/functional/hash.hpp>
#include <condition_variable>
#include <deque>
#include <cstdint>
#include <utility>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <ylt/util/tl/expected.hpp>
#include <chrono>
#include <unordered_set>

#include "client_metric.h"
#include "timer_scheduler.h"
#include "ha/leadership/leader_coordinator.h"
#include "master_client.h"
#include "storage_backend.h"
#include "thread_pool.h"
#include "transfer_engine.h"
#include "transfer_task.h"
#include "types.h"
#include "replica.h"
#include "master_metric_manager.h"
#include "count_min_sketch.h"
#include "local_hot_cache.h"
#include "pinned_buffer_pool.h"
#include "gather_read.h"

namespace mooncake {

class BufferHandle;

class NvmeKvObjectStore;
class SharedNvmeKvBackend;
struct SharedKvIORequest;

class PutOperation;
class DistributedStorageBackend;
class RealClient;
// Defined in config/egm_store_pool_config.h; only referenced by pointer here
// so a public header does not depend on a private one.
struct EgmStorePoolConfig;

std::optional<size_t> GetTransportRegistrationLimit(
    const std::string& protocol);

/**
 * @brief Result of a query operation containing replica information and lease
 * timeout
 */
class QueryResult {
   public:
    /** @brief List of available replicas for the queried key */
    const std::vector<Replica::Descriptor> replicas;
    /** @brief Time point when the lease for this key expires */
    const std::chrono::steady_clock::time_point lease_timeout;
    /** @brief Optional full-object checksum */
    const std::optional<uint64_t> object_checksum;
    /** @brief Tenant scope the master resolved the query to, when the master
     * reports it; readers forward it to disk-replica verify requests */
    const std::optional<std::string> resolved_tenant_id;
    /** @brief Local cache state before fetching these replica descriptors. */
    const HotCachePutToken hot_cache_token;

    QueryResult(
        std::vector<Replica::Descriptor>&& replicas_param,
        std::chrono::steady_clock::time_point lease_timeout_param,
        std::optional<uint64_t> object_checksum_param = std::nullopt,
        std::optional<std::string> resolved_tenant_id_param = std::nullopt,
        HotCachePutToken hot_cache_token_param = {})
        : replicas(std::move(replicas_param)),
          lease_timeout(lease_timeout_param),
          object_checksum(object_checksum_param),
          resolved_tenant_id(std::move(resolved_tenant_id_param)),
          hot_cache_token(hot_cache_token_param) {}

    bool IsLeaseExpired() const {
        return std::chrono::steady_clock::now() >= lease_timeout;
    }

    bool IsLeaseExpired(std::chrono::steady_clock::time_point& now) const {
        return now >= lease_timeout;
    }
};

class Client;

// Phase 1 of RFC #5668: one memory-only operation, owning its in-flight
// transfers and metadata until their completion. Destinations are borrowed:
// their registered allocations must stay alive until wait() returns.
class AsyncMemoryGetManager;
class AsyncMemoryBatchGetTestPeer;

// Typed failure for the async Batch Get pipeline. The async manager resolves
// metadata on a submission thread, so a preflight failure cannot be returned
// synchronously to the caller. Carrying the ErrorCode lets the completion
// path publish the real cause (for example INVALID_PARAMS for an unsupported
// replica route) instead of collapsing every failure into TRANSFER_FAIL.
class AsyncMemoryBatchGetError : public std::runtime_error {
   public:
    AsyncMemoryBatchGetError(ErrorCode code, const std::string& message)
        : std::runtime_error(message), code_(code) {}

    ErrorCode code() const noexcept { return code_; }

   private:
    ErrorCode code_;
};

// A terminal read result is published only after all associated transfer
// futures have been drained. Caller-owned destination memory must remain
// registered and alive until wait() returns.
class AsyncMemoryBatchGet {
   public:
    struct Entry {
        std::string key;
        std::vector<Slice> slices;
        std::optional<QueryResult> query;
        Replica::Descriptor replica;
        std::optional<TransferFuture> transfer;
        size_t bytes = 0;
        int64_t result = static_cast<int64_t>(ErrorCode::INVALID_PARAMS);
    };

    AsyncMemoryBatchGet(std::shared_ptr<Client> owner,
                        std::vector<Entry> entries);
    // Admission handle, completed by the Store-owned async manager.
    AsyncMemoryBatchGet(std::shared_ptr<Client> owner, size_t key_count);
    ~AsyncMemoryBatchGet();

    AsyncMemoryBatchGet(const AsyncMemoryBatchGet&) = delete;
    AsyncMemoryBatchGet& operator=(const AsyncMemoryBatchGet&) = delete;

    bool ready();
    std::vector<int64_t> wait();
    // A timeout only ends the caller's wait; it never cancels in-flight DMA.
    std::optional<std::vector<int64_t>> wait_for(
        std::chrono::milliseconds timeout);

   private:
    friend class AsyncMemoryGetManager;
    friend class AsyncMemoryBatchGetTestPeer;
    friend class Client;
    void Complete(std::vector<int64_t> results);

    // Waits for one entry's transfer, then runs checksum and lease
    // validation. Never propagates: a transport or validation failure becomes
    // that key's terminal result, so one bad key cannot stop the remaining
    // submitted DMA from draining.
    int64_t FinishEntry(Entry& entry);
    // Releases every transfer future only after it reached a terminal state.
    // Called from the destructor path, therefore must never throw.
    void DrainTransfers() noexcept;

    std::shared_ptr<Client> owner_;
    const bool pending_;
    const size_t key_count_;
    std::vector<Entry> entries_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::optional<std::vector<int64_t>> completed_;
    std::atomic<bool> completed_flag_{false};
};

// One bounded Store-owned dispatcher, not one waiting thread per operation.
// The submission thread may resolve and submit L1 while L0 is still running;
// the completion thread independently drains ready operations. Backpressure
// credits cover queued AND submitted transfers.
class AsyncMemoryGetManager {
   public:
    using SubmitFunction = std::function<std::shared_ptr<AsyncMemoryBatchGet>(
        const std::vector<std::string>&,
        const std::vector<std::vector<Slice>>&)>;

    AsyncMemoryGetManager(std::shared_ptr<Client> owner, size_t max_operations,
                          size_t max_bytes, SubmitFunction submit = {});
    ~AsyncMemoryGetManager();

    AsyncMemoryGetManager(const AsyncMemoryGetManager&) = delete;
    AsyncMemoryGetManager& operator=(const AsyncMemoryGetManager&) = delete;

    std::shared_ptr<AsyncMemoryBatchGet> Submit(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<Slice>>& destinations);
    void Drain();
    void CloseAndDrain();
    std::pair<size_t, size_t> InFlight();

   private:
    using MemoryRange = std::pair<uintptr_t, uintptr_t>;
    struct Pending {
        std::shared_ptr<AsyncMemoryBatchGet> operation;
        std::vector<std::string> keys;
        std::vector<std::vector<Slice>> destinations;
    };
    struct Active {
        std::shared_ptr<AsyncMemoryBatchGet> operation;
        std::shared_ptr<AsyncMemoryBatchGet> backend;
        std::vector<MemoryRange> ranges;
        size_t bytes;
    };

    void RunSubmissions();
    void RunCompletions();

    std::shared_ptr<Client> owner_;
    SubmitFunction submit_;
    const size_t max_operations_;
    const size_t max_bytes_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<Pending> queue_;
    std::vector<Active> active_;
    size_t used_bytes_{0};
    bool stopping_{false};
    std::thread submission_thread_;
    std::thread completion_thread_;
};

/**
 * @brief Client for interacting with the mooncake distributed object store
 */
class Client {
   public:
    virtual ~Client();

    // One topology/registration snapshot serves every key or fragment in a
    // batch. Returned names remain owned by that snapshot.
    using HcaAffinity =
        std::function<const std::vector<std::string>&(std::span<const Slice>)>;
    static HcaAffinity MakeHcaAffinity(const Topology& topology,
                                       std::vector<SegmentBufferInfo> buffers);
    static std::optional<SegmentLocality> DiscoverSegmentLocality(
        const Topology& topology, const std::string& location);
    class ReadReplicaSelector {
       public:
        ErrorCode operator()(const std::vector<Replica::Descriptor>& replicas,
                             std::span<const Slice> destinations,
                             Replica::Descriptor& result);

       private:
        friend class Client;
        explicit ReadReplicaSelector(const Client* client) : client_(client) {}
        struct Context {
            HcaAffinity infer;
            std::unordered_set<std::string> endpoints;
        };
        const Client* client_;
        std::unique_ptr<Context> context_;
        bool initialized_{false};
    };
    ReadReplicaSelector MakeReadReplicaSelector() const {
        return ReadReplicaSelector(this);
    }

    ErrorCode ReadColdStagingChunk(const std::string& endpoint,
                                   uint64_t address, void* destination,
                                   size_t size);
    using ColdWriteHandler = std::function<tl::expected<void, ErrorCode>(
        const std::string&, const Replica::Descriptor&,
        const std::vector<Slice>&, std::optional<uint64_t>)>;
    void SetColdWriteHandler(ColdWriteHandler handler) {
        cold_write_handler_ = std::move(handler);
    }
    tl::expected<std::string, ErrorCode> ValidateColdWrite(
        const ColdWriteRequest& request) {
        return master_client_.ValidateColdWrite(request);
    }
    tl::expected<void, ErrorCode> FinishColdWrite(
        const ColdWriteRequest& request) {
        return master_client_.FinishColdWrite(request);
    }

    tl::expected<void, ErrorCode> ReattachColdWrite(
        const ColdWriteRequest& request) {
        return master_client_.ReattachColdWrite(client_id_, request);
    }

    using WriteBufferStager =
        std::function<tl::expected<std::vector<Slice>, ErrorCode>(
            const std::vector<Slice>&)>;

    // Configure once before IO; every host must use the same ordered NS list.
    // Each object resides entirely in one namespace, selected by its key hash.
    void SetSharedKvBackends(
        std::vector<std::shared_ptr<NvmeKvObjectStore>> backends);

    const UUID& getClientId() const { return client_id_; }
    const std::string& tenant_id() const { return master_client_.tenant_id(); }

    /**
     * @brief Creates and initializes a new Client instance
     * @param local_hostname Local host address (IP:Port)
     * @param metadata_connstring Connection string for metadata service
     * @param protocol Transfer protocol ("rdma" or "tcp")
     * @param device_names Comma-separated RDMA device names.
     *        Optional with default auto-discovery. Only required when
     *        auto-discovery is disabled (set env `MC_MS_AUTO_DISC=0`).
     * @param master_server_entry The entry of master server (IP:Port of master
     *        address for non-HA mode, or <backend>://connstring for HA mode,
     *        e.g. etcd://IP:Port;IP:Port;...;IP:Port)
     * @param egm_config Already validated EGM pool selection. Optional; when
     *        null an MNNVL setup is validated against the environment. A
     *        caller that resolved egm_numa_nodes from its own config must pass
     *        it here, otherwise MC_FABRIC_NUMA overrides that explicit list.
     * @return std::optional containing a shared_ptr to Client if successful,
     * std::nullopt otherwise
     */
    static std::optional<std::shared_ptr<Client>> Create(
        const std::string& local_hostname,
        const std::string& metadata_connstring, const std::string& protocol,
        const std::optional<std::string>& device_names = std::nullopt,
        const std::string& master_server_entry = kDefaultMasterAddress,
        const std::shared_ptr<TransferEngine>& transfer_engine = nullptr,
        std::map<std::string, std::string> labels = {},
        const std::string& tenant_id = "default",
        std::shared_ptr<NVMeoFInitiator> nof_initiator = nullptr,
        const EgmStorePoolConfig* egm_config = nullptr);

    // Test-only seam: when set, Client::Create builds the default NoF
    // initiator from this factory instead of CreateNofRuntime() whenever the
    // caller passes no initiator (nullptr). Not thread-safe; set before
    // Create and reset (pass nullptr) after the test.
    static void SetDefaultNofInitiatorFactoryForTesting(
        std::function<std::shared_ptr<NVMeoFInitiator>()> factory);

    // Test-only accessor for the wiring above: the initiator this client
    // ended up with (nullptr = NoF unavailable in this process).
    std::shared_ptr<NVMeoFInitiator> GetNofInitiatorForTesting() const;

    /**
     * @brief Retrieves data for a given key
     * @param object_key Key to retrieve
     * @param slices Vector of slices to store the retrieved data
     * @return ErrorCode indicating success/failure
     */
    tl::expected<void, ErrorCode> Get(const std::string& object_key,
                                      std::vector<Slice>& slices);

    // Memory-backed RDMA only. Queries and transfer submissions happen before
    // return; completion does not. The returned operation holds Client alive.
    // Unsupported replica paths fail before any transfer is submitted.
    std::shared_ptr<AsyncMemoryBatchGet> SubmitAsyncMemoryBatchGet(
        std::shared_ptr<Client> owner, const std::vector<std::string>& keys,
        const std::vector<std::vector<Slice>>& destinations);

    /**
     * @brief Batch retrieve data for multiple keys
     * @param object_keys Keys to query
     * @param slices Map of object keys to their data slices
     */
    std::vector<tl::expected<void, ErrorCode>> BatchGet(
        const std::vector<std::string>& object_keys,
        std::unordered_map<std::string, std::vector<Slice>>& slices);

    /**
     * @brief Batch query IP addresses for multiple client IDs.
     * @param client_ids Vector of client UUIDs to query.
     * @return An expected object containing a map from client_id to their IP
     * address lists on success, or an ErrorCode on failure.
     */
    tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>
    BatchQueryIp(const std::vector<UUID>& client_ids);

    /**
     * @brief Gets object metadata without transferring data
     * @param object_key Key to query
     * @return QueryResult containing replicas and lease timeout, or ErrorCode
     * indicating failure
     */
    tl::expected<QueryResult, ErrorCode> Query(const std::string& object_key);

    /**
     * @brief Read-only variant of Query(): fetches replica metadata without
     * granting a lease, triggering promotion-on-hit, or counting valid_get
     * metrics on the master.
     *
     * The returned QueryResult carries an already-expired lease
     * (lease_ttl_ms is forced to 0): callers must not start data transfers
     * based on it without a subsequent lease-granting Query().
     *
     * Intended for best-effort background paths (e.g. SSD prefetch metadata
     * classification) that must not perturb hot-path state.
     * @param object_key Key to query
     * @return QueryResult containing replicas, or ErrorCode indicating failure
     */
    tl::expected<QueryResult, ErrorCode> QueryReadOnly(
        const std::string& object_key);

    /**
     * @brief Queries replica lists for object keys that match a regex pattern.
     * @param str The regular expression string to match against object keys.
     * @return An expected object containing a map from object keys to their
     * replica descriptors on success, or an ErrorCode on failure.
     */
    tl::expected<
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
        ErrorCode>
    QueryByRegex(const std::string& str);

    /**
     * @brief Batch query object metadata without transferring data
     * @param object_keys Keys to query
     * @return Vector of QueryResult objects containing replicas and lease
     * timeouts
     */
    std::vector<tl::expected<QueryResult, ErrorCode>> BatchQuery(
        const std::vector<std::string>& object_keys);
    std::vector<tl::expected<QueryResult, ErrorCode>> BatchQuery(
        const std::vector<std::string>& object_keys,
        const std::string& tenant_id);

    /**
     * @brief Read-only variant of BatchQuery(); see QueryReadOnly() for the
     * lease/metrics semantics. Per-key results keep input order.
     */
    std::vector<tl::expected<QueryResult, ErrorCode>> BatchQueryReadOnly(
        const std::vector<std::string>& object_keys);
    std::vector<tl::expected<QueryResult, ErrorCode>> BatchQueryReadOnly(
        const std::vector<std::string>& object_keys,
        const std::string& tenant_id);

    tl::expected<void, ErrorCode> VerifyObjectChecksum(
        const std::string& object_key, const std::vector<Slice>& slices,
        size_t object_size, std::optional<uint64_t> expected_checksum);

    /**
     * @brief Batch clear KV cache for specified object keys on a specific
     * segment for a given client.
     * @param object_keys Vector of object key strings to clear.
     * @param client_id The UUID of the client that owns the object keys.
     * @param segment_name The name of the segment (storage device) to clear
     * from.
     * @return An expected object containing a vector of successfully cleared
     * object keys on success, or an ErrorCode on failure.
     */
    tl::expected<std::vector<std::string>, ErrorCode> BatchReplicaClear(
        const std::vector<std::string>& object_keys, const UUID& client_id,
        const std::string& segment_name);

    /**
     * @brief Transfers data using pre-queried object information
     * @param object_key Key of the object
     * @param query_result Previously queried object metadata containing
     * replicas and lease timeout
     * @param slices Vector of slices to store the data
     * @return ErrorCode indicating success/failure
     */
    tl::expected<void, ErrorCode> Get(const std::string& object_key,
                                      const QueryResult& query_result,
                                      std::vector<Slice>& slices);
    tl::expected<void, ErrorCode> Get(const std::string& object_key,
                                      const QueryResult& query_result,
                                      std::vector<Slice>& slices,
                                      uint64_t src_offset);
    std::optional<TransferEngine::ScatterTransferOperation> SubmitScatter(
        const std::vector<TransferEngine::ScatterTransferRange>& transfers,
        TransferIntent intent = TransferIntent::kUnspecified);

    std::optional<StoreScatterTransferOperation> SubmitScatterNative(
        const std::vector<TransferEngine::ScatterTransferRange>& transfers,
        TransferIntent intent = TransferIntent::kUnspecified);

    bool SupportsGatherRead() const {
        return !transfer_engine_->isUsingTent() &&
               store::IsOwnerPushProtocol(protocol_) &&
               transfer_engine_->getTransport(protocol_);
    }
    std::optional<store::GatherReadOperation> SubmitGatherRead(
        const std::string& endpoint,
        const std::vector<store::GatherReadRange>& ranges, void* destination,
        size_t capacity);
    std::optional<store::GatherReadBatchOperation> SubmitGatherReadBatch(
        const std::string& endpoint,
        const std::vector<store::GatherReadTarget>& targets);

    /**
     * @brief Transfers data using pre-queried object information
     * @param object_keys Keys of the objects
     * @param query_results Previously queried object metadata for each key
     * @param slices Map of object keys to their data slices
     * @param group_by_target Read exact-size memory replicas on the same
     * segment with one transfer submission. A failed submission or transfer
     * then fails every key in that group. A size mismatch stays per key.
     * Defaults to false.
     * @return Vector of ErrorCode results for each object
     */
    std::vector<tl::expected<void, ErrorCode>> BatchGet(
        const std::vector<std::string>& object_keys,
        const std::vector<QueryResult>& query_results,
        std::unordered_map<std::string, std::vector<Slice>>& slices,
        bool group_by_target = false);

    struct PutItem {
        ObjectKey key;
        SliceBuffer buffer;
        PieceTarget target;
    };

    /**
     * @brief Multi-producer PiecePut entry point writing contiguous
     * PieceTarget slices into a shared MEMORY object.
     *
     * Callers must keep all slice buffers registered and alive until this call
     * returns. Per-item validation failures (empty key, invalid slices, or
     * out-of-bounds PieceTarget) fail only their own slot locally before RPC,
     * while a replica-validation or transfer failure rolls back only that
     * item's uncompleted span on the master (discarding the whole round only if
     * no other spans remain). Unsupported client modes (`rpc_only`, `cxl`,
     * TENT, TCP v1, KVCS, object checksum), unsupported/invalid config rules
     * (`replica_num == 0`, `prefer_alloc_in_same_node`, NoF/DFS/SharedKV), and
     * per-key hint mismatches fail locally before RPC (and are also enforced by
     * MasterService).
     */
    std::vector<tl::expected<void, ErrorCode>> BatchPut(
        std::span<const PutItem> items, const ReplicateConfig& config = {});

    /**
     * @brief Stores data with replication
     * @param key Object key
     * @param slices Vector of data slices to store
     * @param config Replication configuration
     * @return ErrorCode indicating success/failure
     */
    tl::expected<void, ErrorCode> Put(
        const ObjectKey& key, std::vector<Slice>& slices,
        const ReplicateConfig& config,
        const WriteBufferStager& prepare_memory = {},
        bool require_direct = false);

    // Strict registered-source writes use classic RDMA and physically drain
    // before returning, including errors. The ordinary Put ABI is unchanged.
    tl::expected<void, ErrorCode> Put(const ObjectKey& key,
                                      std::vector<Slice>& slices,
                                      const ReplicateConfig& config,
                                      bool require_direct);

    /**
     * @brief Batch put data with replication
     * @param keys Object keys
     * @param batched_slices Vector of vectors of data slices to store (indexed
     * to match keys)
     * @param config Replication configuration
     * @param group_by_target Write every memory replica on the same segment
     * with one transfer submission. A failed submission or transfer then
     * fails that replica for every key in the group. Defaults to false.
     * prefer_alloc_in_same_node also groups through this path.
     */
    std::vector<tl::expected<void, ErrorCode>> BatchPut(
        const std::vector<ObjectKey>& keys,
        std::vector<std::vector<Slice>>& batched_slices,
        const ReplicateConfig& config);
    std::vector<tl::expected<void, ErrorCode>> BatchPut(
        const std::vector<ObjectKey>& keys,
        std::vector<std::vector<Slice>>& batched_slices,
        const ReplicateConfig& config, const WriteBufferStager& stager,
        bool group_by_target = false);

    /**
     * @brief Write slices into a memory replica at an object-byte offset.
     */
    ErrorCode TransferWriteRange(
        const Replica::Descriptor& replica_descriptor,
        std::vector<Slice>& slices, uint64_t dst_offset,
        TransferIntent intent = TransferIntent::kUnspecified);

    /**
     * @brief Batch ranged read against cached replicas. Fragments from all
     * entries are issued as one scatter transfer so the transport can coalesce
     * everything bound for the same segment, then awaited together. Requires
     * memory replicas. Returns per-entry total bytes transferred or an
     * ErrorCode. Used by session get. No Master RPC.
     */
    std::vector<tl::expected<int64_t, ErrorCode>> BatchTransferReadRanges(
        const std::vector<Replica::Descriptor>& replicas,
        const std::vector<std::vector<Slice>>& slices,
        const std::vector<std::vector<uint64_t>>& src_offsets,
        TransferIntent intent = TransferIntent::kUnspecified,
        std::span<const QueryResult* const> query_results = {});

    /**
     * @brief Batch ranged read from restored LOCAL_DISK arenas.
     *
     * Counterpart of BatchTransferReadRanges the same way BatchGetOffloadObject
     * is the counterpart of BatchGet: one transfer_engine_addr for the batch,
     * plus a restore pointer and object size per entry. Fragments use
     * src_offsets into that restored object. Used by session get after RPC
     * restore into the owner's TE-registered client buffer. No Master RPC.
     */
    std::vector<tl::expected<int64_t, ErrorCode>>
    BatchTransferReadOffloadRanges(
        const std::string& transfer_engine_addr,
        const std::vector<uint64_t>& remote_bases,
        const std::vector<size_t>& remote_sizes,
        const std::vector<std::vector<Slice>>& slices,
        const std::vector<std::vector<uint64_t>>& src_offsets);

    /**
     * @brief Batch ranged write into cached replicas (replication). Fragments
     * from all entries and all memory replicas are issued as one scatter
     * transfer, then awaited together. Returns per-entry logical bytes
     * transferred (counted once, not per replica) or an ErrorCode. Used by
     * session put.
     */
    std::vector<tl::expected<int64_t, ErrorCode>> BatchTransferWriteRanges(
        const std::vector<std::vector<Replica::Descriptor>>& replicas_per_entry,
        const std::vector<std::vector<Slice>>& slices,
        const std::vector<std::vector<uint64_t>>& dst_offsets,
        TransferIntent intent = TransferIntent::kUnspecified);

    /**
     * @brief Upserts data: inserts if key doesn't exist, updates if it does
     * @param key Object key
     * @param slices Vector of data slices to store
     * @param config Replication configuration
     * @return ErrorCode indicating success/failure
     */
    tl::expected<void, ErrorCode> Upsert(const ObjectKey& key,
                                         std::vector<Slice>& slices,
                                         const ReplicateConfig& config);

    /**
     * @brief Batch upsert data with replication
     * @param keys Object keys
     * @param batched_slices Vector of vectors of data slices
     * @param config Replication configuration
     * @param group_by_target Same as BatchPut. Defaults to false.
     */
    std::vector<tl::expected<void, ErrorCode>> BatchUpsert(
        const std::vector<ObjectKey>& keys,
        std::vector<std::vector<Slice>>& batched_slices,
        const ReplicateConfig& config);
    std::vector<tl::expected<void, ErrorCode>> BatchUpsert(
        const std::vector<ObjectKey>& keys,
        std::vector<std::vector<Slice>>& batched_slices,
        const ReplicateConfig& config, const WriteBufferStager& stager,
        bool group_by_target = false);

    /**
     * @brief Removes an object and all its replicas
     * @param key Key to remove
     * @param force If true, skip lease and replication task checks
     * @return ErrorCode indicating success/failure
     */
    tl::expected<void, ErrorCode> Remove(const ObjectKey& key,
                                         bool force = false);

    // Literal prefix union; empty prefixes are invalid.
    tl::expected<long, ErrorCode> RemoveByPrefixes(
        const std::vector<std::string>& prefixes, bool force = false);

    /**
     * @brief Removes objects from the store whose keys match a regex pattern.
     * @param str The regular expression string to match against object keys.
     * @param force If true, skip lease and replication task checks
     * @return An expected object containing the number of removed objects on
     * success, or an ErrorCode on failure.
     */
    tl::expected<long, ErrorCode> RemoveByRegex(const ObjectKey& str,
                                                bool force = false);

    /**
     * @brief Removes all objects and all its replicas
     * @param force If true, skip lease and replication task checks
     * @return tl::expected<long, ErrorCode> number of removed objects or error
     */
    tl::expected<long, ErrorCode> RemoveAll(bool force = false);

    /**
     * @brief Batch remove objects and all their replicas
     * @param keys List of keys to remove
     * @param force If true, skip lease and replication task checks
     * @return Vector of expected results for each key
     */
    std::vector<tl::expected<void, ErrorCode>> BatchRemove(
        const std::vector<ObjectKey>& keys, bool force = false);

    /**
     * @brief Notify master that a disk replica was evicted locally
     * @param key The evicted object key
     * @param replica_type DISK or LOCAL_DISK
     */
    tl::expected<void, ErrorCode> EvictDiskReplica(const std::string& key,
                                                   ReplicaType replica_type);
    tl::expected<void, ErrorCode> EvictDiskReplica(const std::string& key,
                                                   const std::string& tenant_id,
                                                   ReplicaType replica_type);

    // Conditional variant: the master evicts only when its current record is
    // still the replica the caller failed on. See MasterClient for the
    // mixed-version behavior.
    tl::expected<bool, ErrorCode> EvictDiskReplicaIfCurrent(
        const std::string& key, const std::string& tenant_id,
        ReplicaType replica_type, ReplicaID expected_replica_id);

    std::vector<tl::expected<void, ErrorCode>> BatchEvictDiskReplica(
        const std::vector<std::string>& keys, ReplicaType replica_type);
    std::vector<tl::expected<void, ErrorCode>> BatchEvictDiskReplica(
        const std::vector<std::string>& keys, const std::string& tenant_id,
        ReplicaType replica_type);

    std::vector<tl::expected<void, ErrorCode>> BatchEvictLocalDiskBuckets(
        const std::vector<std::string>& scoped_keys,
        const std::vector<uint32_t>& bucket_ends) {
        return master_client_.BatchEvictLocalDiskBuckets(scoped_keys,
                                                         bucket_ends);
    }

    // Per-segment bookkeeping for the staged strict-MNNVL mount.
    struct MnnvlMountState {
        std::atomic<bool> cleanup_confirmed{true};
        UUID id{};
        // These stages are protected by mounted_segments_mutex_.
        bool publication_pending = false;
        bool registration_pending = false;
        bool remountable = false;
        // Mapping extent recorded by the allocator that produced the range
        // (zero = discover it through the driver). Store-allocated HOST_NUMA
        // VMM memory needs it: cuMemGetAddressRange is only documented for
        // cuMemAlloc/cuMemAllocPitch and can report a zero base for a VMM
        // mapping, which would reject a valid Fabric export.
        uint64_t allocation_base = 0;
        size_t allocation_length = 0;
    };

    /**
     * @brief Registers a memory segment to master for allocation
     * @param buffer Memory buffer to register
     * @param size Size of the buffer in bytes
     * @return ErrorCode indicating success/failure
     */
    tl::expected<void, ErrorCode> MountSegment(
        const void* buffer, size_t size, const std::string& protocol = "tcp",
        const std::string& location = kWildcardLocation,
        std::shared_ptr<MnnvlMountState> cleanup_state = {});

    /**
     * @brief Unregisters a memory segment from master
     * @param buffer Memory buffer to unregister
     * @param size Size of the buffer in bytes
     * @return ErrorCode indicating success/failure
     */
    tl::expected<void, ErrorCode> UnmountSegment(const void* buffer,
                                                 size_t size);

    /**
     * @brief Mounts a memory segment and returns its generated Segment UUID.
     *        Logic is identical to MountSegment, but returns the segment id.
     */
    tl::expected<UUID, ErrorCode> MountSegmentAndGetId(
        const void* buffer, size_t size, const std::string& protocol = "tcp",
        const std::string& location = kWildcardLocation,
        std::shared_ptr<MnnvlMountState> cleanup_state = {});

    // Stop Store-owned submissions before removing EGM visibility/backing.
    void StopStoreWorkers();
    std::shared_ptr<TransferEngine> GetTransferEngine() const {
        return transfer_engine_;
    }

    /**
     * @brief Unmounts a segment by its UUID.
     *        Logic is identical to UnmountSegment, but looks up by id.
     * @param grace_period_ms 0 = immediate unmount (legacy behavior).
     */
    tl::expected<void, ErrorCode> UnmountSegmentById(
        const UUID& segment_id, uint64_t grace_period_ms = 0,
        std::function<void(const UUID&)> cleanup_callback = {});

    /**
     * @brief Registers memory buffer with TransferEngine for data transfer
     * @param addr Memory address to register
     * @param length Size of the memory region
     * @param location Device location (e.g. "cpu:0")
     * @param remote_accessible Whether the memory can be accessed remotely
     * @param update_metadata Whether to update metadata service
     * @return ErrorCode indicating success/failure
     */
    tl::expected<void, ErrorCode> RegisterLocalMemory(
        void* addr, size_t length, const std::string& location,
        bool remote_accessible = true, bool update_metadata = true);

    /**
     * @brief Unregisters memory buffer from TransferEngine
     * @param addr Memory address to unregister
     * @param update_metadata Whether to update metadata service
     * @return ErrorCode indicating success/failure
     */
    tl::expected<void, ErrorCode> unregisterLocalMemory(
        void* addr, bool update_metadata = true);

    /**
     * @brief Checks if an object exists
     * @param key Key to check
     * @return ErrorCode::OK if exists, ErrorCode::OBJECT_NOT_FOUND if not
     * exists, other ErrorCode for errors
     */
    tl::expected<bool, ErrorCode> IsExist(const std::string& key);

    /**
     * @brief Point-in-time existence check that grants no read lease.
     *        A `true` result only means the object existed at the time of
     *        the call; it may be evicted before a subsequent Get.
     * @param key Key to check
     * @return Vector of existence results for each key
     */
    tl::expected<bool, ErrorCode> ProbeKey(const std::string& key);

    /**
     * @brief Checks if multiple objects exist
     * @param keys Vector of keys to check
     * @return Vector of existence results for each key
     */
    std::vector<tl::expected<bool, ErrorCode>> BatchIsExist(
        const std::vector<std::string>& keys);

    WeightRpcResult<WeightRevisionMetadata> BeginWeightImport(
        const BeginWeightImportRequest& request);
    WeightRpcResult<WeightRevisionMetadata> BeginWeightUpsert(
        const BeginWeightUpsertRequest& request);
    WeightRpcResult<WeightLineageMetadata> CommitWeightUpsert(
        const CommitWeightUpsertRequest& request);
    WeightRpcResult<WeightLineageMetadata> AbortWeightUpsert(
        const AbortWeightUpsertRequest& request);
    WeightRpcResult<WeightLineageMetadata> GetWeightLineage(
        const GetWeightLineageRequest& request);
    WeightRpcResult<WeightRevisionMetadata> CommitWeightImport(
        const CommitWeightImportRequest& request);
    WeightRpcResult<WeightRevisionMetadata> AbortWeightImport(
        const AbortWeightImportRequest& request);
    WeightRpcResult<WeightRevisionView> GetWeightRevision(
        const GetWeightRevisionRequest& request);
    WeightRpcResult<ListWeightRevisionsResponse> ListWeightRevisions(
        const ListWeightRevisionsRequest& request);
    WeightRpcResult<WeightRevisionLease> AcquireWeightRevisionLease(
        const AcquireWeightRevisionLeaseRequest& request);
    WeightRpcResult<WeightRevisionLease> RenewWeightRevisionLease(
        const RenewWeightRevisionLeaseRequest& request);
    WeightRpcResult<void> ReleaseWeightRevisionLease(
        const ReleaseWeightRevisionLeaseRequest& request);
    WeightRpcResult<WeightResidencyOperation> StartWeightResidencyOperation(
        const StartWeightResidencyOperationRequest& request);
    WeightRpcResult<WeightResidencyOperation> QueryWeightOperation(
        const QueryWeightOperationRequest& request);
    WeightRpcResult<WeightRevisionMetadata> DeleteWeightRevision(
        const DeleteWeightRevisionRequest& request);

    /**
     * @brief Probe multiple objects, optionally leasing the last complete
     *        candidate. LastHitOnly leases the last all-true candidate.
     * @param keys Vector of keys to check
     * @return Per-key existence results in input order
     */
    std::vector<tl::expected<bool, ErrorCode>> BatchProbeKey(
        const std::vector<std::string>& keys,
        const GrantLeasePolicy& policy = {});

    /**
     * @brief Create a copy task to copy an object's replicas to target segments
     * @param key Object key
     * @param targets Target segments
     * @return tl::expected<UUID, ErrorCode> Task ID on success, ErrorCode on
     * failure
     */
    tl::expected<UUID, ErrorCode> CreateCopyTask(
        const std::string& key, const std::vector<std::string>& targets);
    tl::expected<UUID, ErrorCode> CreateCopyTask(
        const std::string& key, const std::string& tenant_id,
        const std::vector<std::string>& targets);

    /**
     * @brief Create a move task to move an object's replica from source segment
     * to target segment
     * @param key Object key
     * @param source Source segment
     * @param target Target segment
     * @return tl::expected<UUID, ErrorCode> Task ID on success, ErrorCode on
     * failure
     */
    tl::expected<UUID, ErrorCode> CreateMoveTask(const std::string& key,
                                                 const std::string& source,
                                                 const std::string& target);
    tl::expected<UUID, ErrorCode> CreateMoveTask(const std::string& key,
                                                 const std::string& tenant_id,
                                                 const std::string& source,
                                                 const std::string& target);

    /**
     * @brief Query a task by task id
     * @param task_id Task ID to query
     * @return tl::expected<QueryTaskResponse, ErrorCode> Task basic info
     * on success, ErrorCode on failure
     */
    tl::expected<QueryTaskResponse, ErrorCode> QueryTask(const UUID& task_id);

    tl::expected<UUID, ErrorCode> CreateDrainJob(
        const CreateDrainJobRequest& request);

    tl::expected<UUID, ErrorCode> CreateTimedDrainJob(
        const CreateDrainJobRequest& request, uint64_t timeout_ms);

    tl::expected<QueryJobResponse, ErrorCode> QueryDrainJob(const UUID& job_id);

    tl::expected<void, ErrorCode> CancelDrainJob(const UUID& job_id);

    tl::expected<ListDrainJobsResponse, ErrorCode> ListDrainJobs(
        const DrainJobListRequest& request);

    tl::expected<ListTasksResponse, ErrorCode> ListTasks(
        const TaskListRequest& request);

    tl::expected<void, ErrorCode> CancelTask(const UUID& task_id);

    /**
     * @brief Get global segment base address for cxl protocol
     * @return Global segment base address
     */
    void* GetBaseAddr();

    /**
     * @brief Mounts a local disk segment into the master.
     * @param enable_offloading If true, enables offloading (write-to-file).
     */
    tl::expected<void, ErrorCode> MountLocalDiskSegment(
        bool enable_offloading, const std::string& write_endpoint = "");

    /**
     * @brief Deregisters this client's local disk segment from the master.
     * Idempotent. The master drops the LOCAL_DISK replicas this client owns, so
     * readers stop being handed a disk whose owner is about to stop serving.
     * Callers must stop offloading first, otherwise the storage heartbeat
     * re-mounts the segment on its next tick.
     */
    tl::expected<void, ErrorCode> UnmountLocalDiskSegment();

    /**
     * @brief Installs the existence probe used by the dangling-replica heal.
     * The probe lives outside this class because the offload file storage is
     * owned by the caller (RealClient), not by Client.
     */
    void SetLocalDiskProbe(
        std::function<std::optional<bool>(const std::string& key)> probe) {
        local_disk_probe_fn_ = std::move(probe);
    }

    /**
     * @brief Heartbeat call to collect object-level statistics and retrieve the
     * set of non-offloaded objects.
     * @param enable_offloading Indicates whether offloading is enabled for this
     * segment.
     * @param offloading_objects On return, contains the tenant-scoped object
     * tasks that require offload.
     */
    tl::expected<void, ErrorCode> OffloadObjectHeartbeat(
        bool enable_offloading,
        std::vector<OffloadTaskItem>& offloading_objects);

    tl::expected<bool, ErrorCode> PollRemoveAll();

    tl::expected<void, ErrorCode> ReportSsdCapacity(
        int64_t ssd_total_capacity_bytes);

    /**
     * @brief Heartbeat-driven pull of pending L2->L1 promotion work for this
     * client. Mirror of OffloadObjectHeartbeat. Returns tenant-scoped tasks the
     * caller (FileStorage) must read from local SSD and stage as MEMORY
     * replicas via PromotionAllocStart + NotifyPromotionSuccess.
     */
    // Virtual to enable subclassing in unit tests.
    virtual tl::expected<void, ErrorCode> PromotionObjectHeartbeat(
        std::vector<PromotionTaskItem>& promotion_objects);

    /**
     * @brief Register a master-side promotion task for SSD prefetch, without
     * the promotion-on-hit admission gate or heartbeat mailbox. This client
     * must hold the key's LOCAL_DISK replica. Best-effort:
     * PROMOTION_ALREADY_EXISTS means skip quietly. The client's tenant
     * applies.
     */
    virtual tl::expected<void, ErrorCode> RegisterPrefetchTask(
        const std::string& object_key, const std::string& tenant_id);

    /**
     * @brief Stage a PROCESSING MEMORY replica for an existing key during
     * L2->L1 promotion. Returns the new replica's descriptor that the caller
     * writes via Transfer Engine before calling NotifyPromotionSuccess.
     */
    virtual tl::expected<PromotionAllocStartResponse, ErrorCode>
    PromotionAllocStart(const std::string& key, uint64_t size,
                        const std::vector<std::string>& preferred_segments);
    virtual tl::expected<PromotionAllocStartResponse, ErrorCode>
    PromotionAllocStart(const std::string& key, const std::string& tenant_id,
                        uint64_t size,
                        const std::vector<std::string>& preferred_segments);

    /**
     * @brief Commit a staged MEMORY replica to COMPLETE; called after the
     * client has written the bytes via Transfer Engine.
     */
    virtual tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const std::string& key);
    virtual tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const std::string& key, const std::string& tenant_id);

    /**
     * @brief Release master-side promotion task after a client-side failure
     * between PromotionAllocStart and the transfer's completion. Idempotent.
     */
    virtual tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const std::string& key);
    virtual tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const std::string& key, const std::string& tenant_id);

    /**
     * @brief Write `slices` into the memory replica described by
     * `memory_descriptor` via Transfer Engine. Used by FileStorage to fill a
     * PROCESSING memory replica staged by PromotionAllocStart before calling
     * NotifyPromotionSuccess.
     */
    virtual ErrorCode PromotionWrite(
        const Replica::Descriptor& memory_descriptor,
        std::vector<Slice>& slices);

    /**
     * @brief Performs a batched read of multiple objects using a
     * high-throughput Transfer Engine.
     */
    tl::expected<void, ErrorCode> BatchGetOffloadObject(
        const std::string& transfer_engine_addr,
        const std::vector<std::string>& keys,
        const std::vector<uintptr_t>& pointers,
        const std::unordered_map<std::string, std::vector<Slice>>&
            batch_slices);

    tl::expected<void, ErrorCode> BatchGetOffloadObject(
        const std::string& transfer_engine_addr,
        const std::vector<std::string>& keys,
        const std::vector<uintptr_t>& pointers,
        const std::unordered_map<std::string, std::vector<Slice>>& batch_slices,
        OffloadBufferAccess buffer_access,
        TransferIntent intent = TransferIntent::kForegroundGet);

    /**
     * @brief Notifies the master that offloading of specified objects has
     * succeeded.
     * @param keys         A list of object keys (names) that were successfully
     * offloaded.
     * @param metadatas    The corresponding metadata for each offloaded object,
     * including size, storage location, etc.
     */
    tl::expected<void, ErrorCode> NotifyOffloadSuccess(
        const std::vector<std::string>& keys,
        const std::vector<StorageObjectMetadata>& metadatas);
    tl::expected<void, ErrorCode> NotifyOffloadSuccess(
        const std::vector<OffloadTaskItem>& tasks,
        const std::vector<StorageObjectMetadata>& metadatas);
    void SetDfsStorageBackend(
        std::shared_ptr<DistributedStorageBackend> backend);

    /**
     * @brief Fetch tasks assigned to a client
     * @param batch_size Number of tasks to fetch
     * @return tl::expected<std::vector<TaskAssignment>, ErrorCode> list of
     * tasks on success, ErrorCode on failure
     */
    tl::expected<std::vector<TaskAssignment>, ErrorCode> FetchTasks(
        size_t batch_size);

    /**
     * @brief Mark the task as complete
     * @param task_complete Task complete request
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    tl::expected<void, ErrorCode> MarkTaskToComplete(
        const TaskCompleteRequest& task_complete);

    // For human-readable metrics
    tl::expected<std::string, ErrorCode> GetSummaryMetrics() {
        if (metrics_ == nullptr) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        return metrics_->summary_metrics();
    }

    tl::expected<MasterMetricManager::CacheHitStatDict, ErrorCode>
    CalcCacheStats() {
        return master_client_.CalcCacheStats();
    }

    void ObserveTransferOperation(TransferOperationKind kind,
                                  const std::string& op_name, uint64_t bytes,
                                  uint64_t latency_us) {
        if (metrics_ != nullptr) {
            metrics_->ObserveTransferOperation(kind, op_name, bytes,
                                               latency_us);
        }
    }

    // For Prometheus-style metrics
    tl::expected<std::string, ErrorCode> SerializeMetrics() {
        if (metrics_ == nullptr) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        std::string str;
        metrics_->serialize(str);
        return str;
    }

    SsdMetric* GetSsdMetricPtr() {
        return metrics_ ? &metrics_->ssd_metric : nullptr;
    }

    DfsMetric* GetDfsMetricPtr() {
        return metrics_ ? &metrics_->dfs_metric : nullptr;
    }

    [[nodiscard]] std::string GetTransportEndpoint() {
        return transfer_engine_->getLocalIpAndPort();
    }

    std::function<tl::expected<void, ErrorCode>()> WeightMemoryRelease(
        void* address) const;

    [[nodiscard]] const std::string& GetProtocol() const { return protocol_; }

    [[nodiscard]] bool SupportsStrictDirectRead() const {
        return transfer_engine_ && !transfer_engine_->isUsingTent();
    }

    [[nodiscard]] bool SupportsExternalBufferRegistration() const {
        return owns_transfer_engine_ && SupportsStrictDirectRead();
    }

    [[nodiscard]] bool HasClassicTransport(const std::string& protocol) const {
        return SupportsStrictDirectRead() &&
               transfer_engine_->getTransport(protocol) != nullptr;
    }

    // Check the TE segment used for routing, not the Store allocator's
    // protocol hint (which may still contain its historical TCP default).
    [[nodiscard]] bool CanReadDirectToDevice(const Replica::Descriptor& replica,
                                             bool destination_registered) const;

    [[nodiscard]] bool CanUseLocalMemcpy(const std::string& endpoint) const {
        return transfer_submitter_ != nullptr &&
               transfer_submitter_->canUseLocalMemcpy(endpoint);
    }

    /**
     * @brief Get the endpoint address for segment operations.
     * @return For P2PHANDSHAKE mode, returns the actual RPC endpoint (IP:Port).
     *         For other modes, returns the logical local hostname used for
     * segment registration.
     */
    [[nodiscard]] std::string GetSegmentEndpoint() {
        return (metadata_connstring_ == P2PHANDSHAKE) ? GetTransportEndpoint()
                                                      : local_hostname_;
    }

    // Return sorted NUMA node IDs that have at least one RDMA NIC.
    [[nodiscard]] std::vector<int> GetNicNumaNodes() const;

    tl::expected<Replica::Descriptor, ErrorCode> GetPreferredReplica(
        const std::vector<Replica::Descriptor>& replica_list);

    std::unordered_set<std::string> GetLocalEndpoints() const {
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        std::unordered_set<std::string> endpoints;
        for (const auto& [segment_id, segment] : mounted_segments_) {
            endpoints.insert(segment.te_endpoint);
        }
        return endpoints;
    }

    bool CanUseLocalMemcpy(const Replica::Descriptor& replica) const {
        if (!replica.is_memory_replica()) return false;
        return CanUseLocalMemcpy(replica.get_memory_descriptor()
                                     .buffer_descriptor.transport_endpoint_);
    }

    /**
     * @brief Whether a DFS replica is served by an fs adapter that accepts
     * arbitrary host read buffers, so a host destination can be read into
     * directly without a staging buffer.
     */
    bool CanReadDfsReplicaIntoHostMemory(
        const Replica::Descriptor& replica) const;

    /**
     * @brief Check if local hot cache is enabled
     * @return true if hot cache is enabled, false otherwise
     */
    bool IsHotCacheEnabled() const { return hot_cache_ != nullptr; }

    /**
     * @brief Get the local hot cache instance.
     * @return shared_ptr to LocalHotCache, or nullptr if disabled.
     */
    std::shared_ptr<LocalHotCache> GetHotCache() const { return hot_cache_; }

    /**
     * @brief Get the number of cache blocks in local hot cache
     * @return Number of cache blocks if hot cache is enabled, 0 otherwise
     */
    size_t GetLocalHotCacheBlockCount() const {
        if (hot_cache_ != nullptr) {
            return hot_cache_->GetCacheSize();
        }
        return 0;
    }

    bool is_ping_healthy() const { return last_ping_success_.load(); }

    /**
     * @brief Get current frequency admission count for a key.
     * @return estimated count, or 0 if admission sketch is disabled.
     */
    uint8_t GetAdmissionCount(const std::string& key) const {
        if (admission_sketch_ == nullptr) {
            return 0;
        }
        return admission_sketch_->count(key);
    }

    /**
     * @brief Decide whether a key should be admitted to local hot cache.
     * Updates admission sketch only when cache was not used.
     */
    bool ShouldAdmitToHotCache(const std::string& key, bool cache_used) {
        if (!(hot_cache_ && !cache_used)) {
            return false;
        }
        if (admission_sketch_ == nullptr) {
            return true;
        }
        return admission_sketch_->increment(key) >= admission_threshold_;
    }

    bool IsReplicaOnLocalMemory(const Replica::Descriptor& replica);

    // First half of BatchPut only (size-only slices → StartBatchPut).
    // Used by RealClient put sessions; not a Master API facade.
    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    StartBatchPutForSizes(const std::vector<std::string>& keys,
                          const std::vector<uint64_t>& object_sizes,
                          const ReplicateConfig& config);

    // Finalize/revoke a put session for a batch of keys. Thin wrappers over
    // the master client, exposed so RealClient put sessions can end/revoke
    // without touching Client internals. Same RPC path as FinalizeBatchPut.
    std::vector<tl::expected<void, ErrorCode>> BatchPutEnd(
        const std::vector<ObjectMeta>& object_metas,
        ReplicaType replica_type = ReplicaType::ALL);
    std::vector<tl::expected<void, ErrorCode>> BatchPutRevoke(
        const std::vector<std::string>& keys,
        ReplicaType replica_type = ReplicaType::ALL);

    // What the dangling-replica probe established for one key. The Put path
    // retries only on kEvicted; the batch-get path also retries on kPresent,
    // because a batch read dies wholesale and a healthy key swept in by a
    // sibling's wiped file must be re-read, not just left unevicted.
    enum class DiskReplicaHealResult {
        // Not a lone client-owned LOCAL_DISK replica; nothing to heal.
        kNotDangling,
        // The probe could not answer (transport/config trouble); leave
        // everything as it was.
        kUnknown,
        // The backing file provably exists; nothing was evicted.
        kPresent,
        // The backing file is proven gone and the dangling replica was
        // evicted, so the operation can be retried.
        kEvicted,
    };

    // When PutStart reports OBJECT_ALREADY_EXISTS, check whether every
    // completed replica is a LOCAL_DISK replica owned by this client, and ask
    // the installed probe (FileStorage::Exists over the offload files) whether
    // the backing file is gone (issue #3709). Only then evict the dangling
    // replica so the Put can be retried; any other outcome keeps the old
    // idempotent path. The batch-get path uses the same heal after a failed
    // SSD read (#3884).
    DiskReplicaHealResult healDanglingLocalDiskReplica(const ObjectKey& key);

    // Reads one byte window of each DISK or DFS replica. `windows[i]` receives
    // `windows[i].size` bytes starting at `value_offsets[i]` in the value.
    std::vector<tl::expected<void, ErrorCode>> BatchReadFileReplicaRanges(
        const std::vector<std::string>& keys,
        const std::vector<Replica::Descriptor>& replicas,
        const std::vector<Slice>& windows,
        const std::vector<uint64_t>& value_offsets);

   protected:
    /**
     * @brief Constructor exposed to subclasses for testing only; production
     * code must go through Create().
     */
    Client(const std::string& local_hostname,
           const std::string& metadata_connstring, const std::string& protocol,
           const std::map<std::string, std::string>& labels = {},
           const std::string& tenant_id = "default");

    /**
     * @brief Prepare and use the storage backend for persisting data.
     * Exposed to subclasses for testing only.
     * @return ErrorCode::OK on success. On failure no storage backend is
     * retained, so persistence stays disabled.
     */
    ErrorCode PrepareStorageBackend(const std::string& storage_root_dir,
                                    const std::string& fsdir,
                                    bool enable_eviction = true,
                                    uint64_t quota_bytes = 0);

   private:
    friend class RealClient;

    struct CreateFailure {
        ErrorCode code;
        bool retryable_on_new_endpoint = false;
    };

    static tl::expected<std::shared_ptr<Client>, CreateFailure> CreateWithError(
        const std::string& local_hostname,
        const std::string& metadata_connstring, const std::string& protocol,
        const std::optional<std::string>& device_names,
        const std::string& master_server_entry,
        const std::shared_ptr<TransferEngine>& transfer_engine,
        std::map<std::string, std::string> labels, const std::string& tenant_id,
        std::shared_ptr<NVMeoFInitiator> nof_initiator,
        const EgmStorePoolConfig* egm_config = nullptr);

    bool CanTransferDirectMemory(const Replica::Descriptor& replica,
                                 bool registered, bool allow_nvlink) const;
    /**
     * @brief Internal helper functions for initialization and data transfer
     */
    ErrorCode ConnectToMaster(const std::string& master_server_entry);
    // The BatchPutStart counterpart: heals the OBJECT_ALREADY_EXISTS subset
    // with one batched replica-list query and one batched evict, then retries
    // PutStart for just the evicted keys and splices the responses back, so a
    // healthy idempotent batch pays one extra RPC and no evictions.
    void healDanglingLocalDiskBatchStarts(
        std::vector<PutOperation>& ops,
        const std::vector<size_t>& active_indices,
        const std::vector<size_t>& already_exists,
        const std::vector<std::string>& keys,
        const std::vector<std::vector<uint64_t>>& slice_lengths,
        const ReplicateConfig& config);

    void EnterHaRuntimeMode();
    ErrorCode InitTransferEngine(const std::string& local_hostname,
                                 const std::string& metadata_connstring,
                                 const std::string& protocol,
                                 const std::optional<std::string>& device_names,
                                 bool& retryable_on_new_endpoint);
    void InitTransferSubmitter();
    // Submits one transfer without waiting for it. The caller must get() the
    // returned future before it releases the slices or the replica.
    tl::expected<TransferFuture, ErrorCode> SubmitSingleTransfer(
        const Replica::Descriptor& replica_descriptor,
        std::vector<Slice>& slices, TransferRequest::OpCode op_code,
        TransferIntent intent = TransferIntent::kUnspecified);
    ErrorCode TransferData(
        const Replica::Descriptor& replica_descriptor,
        std::vector<Slice>& slices, TransferRequest::OpCode op_code,
        TransferIntent intent = TransferIntent::kUnspecified);
    ErrorCode TransferReadInternal(
        const Replica::Descriptor& replica_descriptor,
        std::vector<Slice>& slices, uint64_t src_offset);
    // Internal async range submission helpers (return the transfer future).
    // Used by the synchronous TransferReadRange/WriteRange and the batch
    // range transfer methods; not part of the public API.
    std::optional<TransferFuture> SubmitRangeRead(
        const Replica::Descriptor& replica_descriptor,
        std::vector<Slice>& slices, uint64_t src_offset);
    std::optional<TransferFuture> SubmitRangeWrite(
        const Replica::Descriptor& replica_descriptor,
        std::vector<Slice>& slices, uint64_t dst_offset,
        TransferIntent intent = TransferIntent::kUnspecified);
    ErrorCode TransferWrite(
        const Replica::Descriptor& replica_descriptor,
        std::vector<Slice>& slices,
        TransferIntent intent = TransferIntent::kUnspecified);
    // Writes the slices to every memory and NoF replica in the list. All
    // transfers are submitted before any is waited on. Returns the type and
    // result of each such replica, in order.
    std::vector<std::pair<ReplicaType, ErrorCode>> WriteMemoryAndNofReplicas(
        const std::vector<Replica::Descriptor>& replicas,
        std::vector<Slice>& slices, bool require_direct = false);
    ErrorCode TransferRead(
        const Replica::Descriptor& replica_descriptor,
        std::vector<Slice>& slices,
        TransferIntent intent = TransferIntent::kUnspecified);
    ErrorCode TransferReadRange(const Replica::Descriptor& replica_descriptor,
                                std::vector<Slice>& slices,
                                uint64_t src_offset);
    ErrorCode ReadDfsReplica(const std::string& key,
                             const Replica::Descriptor& replica_descriptor,
                             std::vector<Slice>& slices);
    void ReconcileMissingKvcsReplica(
        const std::string& key, const QueryResult& query_result,
        const Replica::Descriptor& replica_descriptor);
    tl::expected<uint64_t, ErrorCode> ComputeObjectChecksumForSlices(
        const std::string& object_key, const std::vector<Slice>& slices,
        size_t object_size);

    void PutToLocalFile(const std::string& object_key,
                        const std::vector<Slice>& slices,
                        const DiskDescriptor& disk_descriptor);
    /**
     * @brief Initialize local hot cache
     * @return ErrorCode::OK if disabled or initialized successfully;
     * ErrorCode::INVALID_PARAMS if cache allocation or registration fails
     */
    ErrorCode InitLocalHotCache();

    /**
     * @brief Unregister local hot cache backing memory from TransferEngine.
     */
    void UnregisterLocalHotCacheMemory();

    /**
     * @brief Redirect replica descriptor to local hot cache if cache hit
     * @param key Object key
     * @param replica Replica descriptor
     * @return true if cache hit and replica descriptor was updated, false
     * otherwise
     */
    bool RedirectToHotCache(const std::string& key,
                            Replica::Descriptor& replica);

    /**
     * @brief Asynchronously process slices and update hot cache for TE
     * transfers.
     * @param key Object key.
     * @param slices Vector of slices to check and cache.
     * @param replica Replica descriptor to identify slice sources.
     */
    void ProcessSlicesAsync(const std::string& key,
                            const std::vector<Slice>& slices,
                            const Replica::Descriptor& replica,
                            HotCachePutToken token);

    /**
     * @brief Find the first complete replica from a replica list
     * @param replica_list List of replicas to search through
     * @param replica the first complete replica (file or memory)
     * @return ErrorCode::OK if found, ErrorCode::INVALID_REPLICA if no complete
     * replica
     */
    ErrorCode FindFirstCompleteReplica(
        const std::vector<Replica::Descriptor>& replica_list,
        Replica::Descriptor& replica) const;

    /**
     * @brief Batch put helper methods for structured approach
     */
    std::vector<PutOperation> CreatePutOperations(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& batched_slices);
    void StartBatchPut(std::vector<PutOperation>& ops,
                       const ReplicateConfig& config);
    void ComputeBatchObjectChecksums(std::vector<PutOperation>& ops);
    void StageWriteBuffersForRemoteReplicas(std::vector<PutOperation>& ops,
                                            const WriteBufferStager& stager);
    void SubmitTransfers(std::vector<PutOperation>& ops, bool group_by_target);
    void WaitForTransfers(std::vector<PutOperation>& ops);
    void SubmitDfsWrites(std::vector<PutOperation>& ops);
    void FinalizeBatchPut(std::vector<PutOperation>& ops);
    void StartBatchUpsert(std::vector<PutOperation>& ops,
                          const ReplicateConfig& config);
    void FinalizeBatchUpsert(std::vector<PutOperation>& ops);
    std::vector<tl::expected<void, ErrorCode>> CollectResults(
        const std::vector<PutOperation>& ops);

    // Multi-producer PiecePut batch pipeline (defined in client_service.cpp).
    struct PiecePutPipeline;

    std::vector<ErrorCode> WriteDfsReplicas(
        const std::vector<std::string>& keys,
        const std::vector<const std::vector<Slice>*>& slice_lists,
        const std::vector<DistributedFSDescriptor>& descriptors);

    ReplicateConfig AttachHostId(const ReplicateConfig& config) const;
    HcaAffinity MakeHcaAffinity() const;
    void AttachHcaAffinity(ReplicateConfig& config,
                           const std::vector<Slice>& slices) const;
    template <typename SlicesAt>
    void AttachBatchHcaAffinity(ReplicateConfig& request, size_t count,
                                SlicesAt&& slices_at) const;
    template <typename SlicesAt>
    std::optional<ReplicateConfig> PrepareBatchStartConfig(
        const ReplicateConfig& base_config, size_t active_count,
        std::span<const size_t> subset_indices, SlicesAt&& slices_at) const;

    // Shared NVMe KV IO helpers.
    tl::expected<void, ErrorCode> InitSharedNvmeKv();

    void SubmitSharedKvWrites(std::vector<PutOperation>& ops);

    std::vector<tl::expected<void, ErrorCode>> ReadSharedKvReplicas(
        const std::vector<SharedKvIORequest>& requests);

    std::vector<tl::expected<void, ErrorCode>> WriteSharedKvReplicas(
        const std::vector<SharedKvIORequest>& requests);

    // Client identification
    const UUID client_id_;

    // Client-side metrics
    std::unique_ptr<ClientMetric> metrics_;

    // Core components
    std::shared_ptr<TransferEngine> transfer_engine_;
    bool owns_transfer_engine_ = true;
    std::unique_ptr<store::GatherReadService> gather_service_;
    // Protects only gather_endpoint_; never held across an RPC.
    std::mutex gather_endpoint_mutex_;
    std::string gather_endpoint_;
    std::mutex gather_clients_mutex_;
    // Only Store-owned allocations may be retained past the read. The same
    // mutex protects these registrations and the per-client staging pool.
    std::map<uintptr_t, std::shared_ptr<BufferHandle>> gather_outputs_;
    std::shared_ptr<store::GatherReadStagingPool> gather_staging_;
    struct GatherOutputs {
        explicit GatherOutputs(Client& client) : client(client) {}
        GatherOutputs(const GatherOutputs&) = delete;
        void add(const std::shared_ptr<BufferHandle>& buffer);
        ~GatherOutputs();
        Client& client;
        std::vector<uintptr_t> addresses;
    };
    std::shared_ptr<void> RetainGatherOutputs(
        const std::vector<store::GatherReadTarget>& targets) const;
    // Created on first use under gather_clients_mutex_. Join before TE
    // teardown.
    std::unique_ptr<ThreadPool> gather_prewarm_;
    struct GatherReadClientPool
        : std::enable_shared_from_this<GatherReadClientPool> {
        std::shared_ptr<store::GatherReadClient> Reserve(
            const std::string& owner, std::shared_ptr<TransferEngine> engine,
            MasterClient& master, ThreadPool& workers);
        std::mutex mutex;
        uint64_t generation = 0;
        bool refreshing = false;
        std::condition_variable cv;
        std::string endpoint;
        std::chrono::steady_clock::time_point refresh_at{};
        std::chrono::steady_clock::time_point prewarm_retry_at{};
        std::vector<std::shared_ptr<store::GatherReadClient>> clients;
        size_t target_clients = 8;
        bool prewarming = false;
        bool stopping = false;
    };
    std::unordered_map<std::string, std::shared_ptr<GatherReadClientPool>>
        gather_clients_;
    MasterClient master_client_;
    ColdWriteHandler cold_write_handler_;
    std::unique_ptr<TransferSubmitter> transfer_submitter_;
    // NoF initiator injected by RealClient; nullptr when NoF is unavailable.
    std::shared_ptr<NVMeoFInitiator> nof_initiator_;

    // Mutex to protect mounted_segments_
    mutable std::mutex mounted_segments_mutex_;
    std::unordered_map<UUID, Segment, boost::hash<UUID>> mounted_segments_;
    std::unordered_map<UUID, std::shared_ptr<MnnvlMountState>,
                       boost::hash<UUID>>
        mnnvl_mount_states_;
    std::mutex stop_workers_mutex_;
    bool store_workers_stopped_ = false;
    friend class EgmStoreLifecycleTestPeer;
    // Fault injection is confined to the test peer; production uses TE/Master.
    struct MnnvlLifecycleOps {
        std::function<int(void*, size_t, const std::string&)> register_memory;
        // Export confirmation, used only with an injected fake engine: the
        // real engine rejects a registration that published no export.
        std::function<bool(void*, size_t)> exported;
        std::function<tl::expected<void, ErrorCode>(const Segment&)> mount;
        std::function<tl::expected<void, ErrorCode>(const UUID&)> unmount;
        std::function<int(void*)> unregister_memory;
        std::function<int()> drain;
    };
    std::unique_ptr<MnnvlLifecycleOps> mnnvl_ops_for_test_;
    tl::expected<void, ErrorCode> CleanupMnnvlMount(const Segment& segment);

    // Segments in graceful unmount: readable by remote peers, not allocatable
    // locally. TE MR remains registered until master confirms removal.
    std::unordered_map<UUID, Segment, boost::hash<UUID>>
        gracefully_unmounting_segments_;
    std::unordered_map<UUID, std::function<void(const UUID&)>,
                       boost::hash<UUID>>
        graceful_unmount_cleanup_callbacks_;

    /**
     * @brief Internal helper to unmount a segment by iterator.
     *        Caller must hold mounted_segments_mutex_.
     */
    tl::expected<void, ErrorCode> UnmountSegmentImpl(
        std::unordered_map<UUID, Segment, boost::hash<UUID>>::iterator it);

    void StartGracefulUnmountTimer(const UUID& segment_id,
                                   uint64_t grace_period_ms);
    void OnGracefulUnmountTimer(const UUID& segment_id, int retry_left);
    bool WaitForGracefulUnmountDelay(std::chrono::milliseconds delay);
    std::mutex graceful_unmount_timer_mutex_;
    std::condition_variable graceful_unmount_timer_cv_;
    bool graceful_unmount_timer_stopping_{false};

    // Configuration
    const std::string local_hostname_;
    const std::string host_id_;
    const std::optional<PhysicalPlacement> physical_placement_;
    const std::string metadata_connstring_;
    const std::string protocol_;
    const bool object_checksum_enabled_;

    // Client persistent thread pool for async operations
    // Pinned host memory pool for GPU D2H staging (must outlive
    // write_thread_pool_)
    std::unique_ptr<PinnedBufferPool> pinned_buffer_pool_;
    ThreadPool write_thread_pool_;
    std::shared_ptr<StorageBackend> storage_backend_;
    std::shared_ptr<DistributedStorageBackend> dfs_storage_backend_;
    std::shared_ptr<SharedNvmeKvBackend> shared_kv_backend_;

    // Probe used by healDanglingLocalDiskReplica to prove a completed
    // LOCAL_DISK replica's backing file is gone. Installed by the owner of
    // the offload file storage (RealClient); unset means no local-disk
    // offload is active and the heal stays inert. true: file is gone,
    // false: file present, nullopt: unknown (keep the old path).
    std::function<std::optional<bool>(const std::string& key)>
        local_disk_probe_fn_;

    // For high availability
    std::unique_ptr<ha::LeaderCoordinator> leader_coordinator_;
    std::mutex leader_switch_mutex_;
    std::optional<ha::MasterView> current_master_view_;
    std::string direct_master_address_;
    std::thread leader_monitor_thread_;
    std::atomic<bool> leader_monitor_running_{false};
    struct StorageHeartbeatState;
    std::once_flag storage_control_plane_once_;
    std::unique_ptr<StorageHeartbeatState> storage_heartbeat_state_;
    TimerScheduler control_plane_scheduler_{2};
    TimerScheduler::TimerPtr storage_heartbeat_timer_;
    TimerScheduler::TimerPtr task_poll_timer_;
    std::atomic<bool> last_ping_success_{false};
    std::atomic<bool> segment_desc_publish_pending_{false};
    std::atomic<bool> rpc_meta_publish_pending_{false};
    ErrorCode ConnectMasterEndpoint(const std::string& address);
    ErrorCode SwitchLeader(const ha::MasterView& target_view);
    void LeaderMonitorThreadMain();
    TimerScheduler::Duration RunStorageHeartbeatTick();
    void EnsureStorageControlPlaneStarted();
    void PollAndDispatchTasks();
    void SubmitTask(const TaskAssignment& assignment);

    // For task management
    // Client-side task representation
    struct ClientTask {
        TaskAssignment assignment;
        uint32_t retry_count = 0;

        void increment_retry() { retry_count++; }
    };

    void ExecuteTask(const ClientTask& client_task);

    tl::expected<void, ErrorCode> ExecuteReplicaTransfer(
        const std::string& key, const std::string& action_name,
        std::function<tl::expected<void, ErrorCode>()> end_fn,
        std::function<tl::expected<void, ErrorCode>()> revoke_fn,
        const Replica::Descriptor& source,
        const std::vector<Replica::Descriptor>& targets, const UUID* task_id);

    bool IsTaskCancellationRequested(const UUID* task_id);

    /**
     * @brief Copy an object's replica to target segments
     * @param key Object key
     * @param source Source segment
     * @param targets Target segments
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    tl::expected<void, ErrorCode> Copy(const std::string& key,
                                       const std::string& source,
                                       const std::vector<std::string>& targets);
    tl::expected<void, ErrorCode> Copy(const std::string& key,
                                       const std::string& tenant_id,
                                       const std::string& source,
                                       const std::vector<std::string>& targets);
    tl::expected<void, ErrorCode> Copy(
        const std::string& key, const std::string& tenant_id,
        const std::string& source, const std::vector<std::string>& targets,
        const UUID& dynamic_replication_lease_id,
        uint64_t dynamic_replication_version_epoch,
        const UUID* task_id = nullptr);

    /**
     * @brief Move an object's replica from source segment to target segment
     * @param key Object key
     * @param source Source segment
     * @param target Target segment
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    tl::expected<void, ErrorCode> Move(const std::string& key,
                                       const std::string& source,
                                       const std::string& target);
    tl::expected<void, ErrorCode> Move(
        const std::string& key, const std::string& tenant_id,
        const std::string& source, const std::string& target,
        const UUID* task_id = nullptr,
        bool* target_allocation_failed = nullptr);

    // Task thread pool for async task execution
    ThreadPool task_thread_pool_;
    std::atomic<bool> task_running_{true};

    // Task polling configuration
    static constexpr size_t kTaskBatchSize =
        16;  // Number of tasks to fetch per poll

    bool te_initialized_{false};

    // Local hot cache and async handler
    std::shared_ptr<LocalHotCache> hot_cache_;
    std::unique_ptr<LocalHotCacheHandler> hot_cache_handler_;
    bool hot_cache_memory_registered_{false};

    // Frequency admission: only cache keys whose CMS count >= threshold
    std::unique_ptr<CountMinSketch> admission_sketch_;
    uint8_t admission_threshold_ = 2;
};

}  // namespace mooncake
