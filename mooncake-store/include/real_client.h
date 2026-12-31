#pragma once

#include <array>
#include <thread>

#include "cold_write.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/client_buffer_allocation.h"
#include "timer_scheduler.h"
#include "client_buffer.h"
#include "client_service.h"
#include "config/offload_read_chunk_config.h"
#include "device/cuda_ipc_buffer.h"
#include "mutex.h"
#include "common/network.h"
#include "pyclient.h"
#include "nof/nof_runtime.h"
#include "rpc_types.h"
#include "ssd_prefetcher.h"
#if defined(USE_SUNRISE)
#include "sunrise_allocator.h"
#endif
#include <ylt/coro_http/coro_http_server.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/coro_io/coro_io.hpp>
#include <async_simple/coro/Lazy.h>

namespace mooncake {

class RealClient;

namespace test {
class PrefetchTeardownTest;
class RealClientTeardownTest;
}  // namespace test
namespace testing {
class DummyClientSessionTest;
}  // namespace testing
class NvlinkHostNumaAllocation;
struct EgmStorePoolConfig;
class RegisteredPinnedRegion;
class UdsAcceptor;
class UdsConnection;

// Global resource tracker to handle cleanup on abnormal termination
class ResourceTracker {
   public:
    // Get the singleton instance
    static ResourceTracker &getInstance();

    // Register a DistributedObjectStore instance for cleanup
    void registerInstance(const std::shared_ptr<PyClient> &instance);

   private:
    ResourceTracker();
    ~ResourceTracker();

    // Prevent copying
    ResourceTracker(const ResourceTracker &) = delete;
    ResourceTracker &operator=(const ResourceTracker &) = delete;

    // Cleanup all registered resources
    void cleanupAllResources();

    // Signal handler function
    static void signalHandler(int signal);

    // Exit handler function
    static void exitHandler();

    Mutex mutex_;
    std::vector<std::weak_ptr<PyClient>> instances_ GUARDED_BY(mutex_);

    // Ensure cleanup runs at most once
    std::atomic<bool> cleaned_{false};

    // Dedicated signal handling thread
    void startSignalThread();
    std::once_flag signal_once_{};
    std::jthread signal_thread_{};  // joins on destruction
};

class RealClient : public PyClient {
   public:
    RealClient();
    ~RealClient();

    // Factory to create shared instances and auto-register to ResourceTracker
    static std::shared_ptr<RealClient> create();

    int setup_real(
        const std::string &local_hostname, const std::string &metadata_server,
        size_t global_segment_size = 1024 * 1024 * 16,
        size_t local_buffer_size = 1024 * 1024 * 16,
        const std::string &protocol = "tcp",
        const std::string &rdma_devices = "",
        const std::string &master_server_addr = "127.0.0.1:50051",
        const std::shared_ptr<TransferEngine> &transfer_engine = nullptr,
        const std::string &ipc_socket_path = "",
        bool enable_ssd_offload = false,
        const std::string &ssd_offload_path = "",
        const std::string &tenant_id = "default",
        bool enable_client_http_server = false,
        int client_http_port = DEFAULT_CLIENT_HTTP_PORT);

    int setup_dummy(size_t mem_pool_size, size_t local_buffer_size,
                    const std::string &server_address,
                    const std::string &ipc_socket_path) {
        // Real client does not support dummy setup
        return -1;
    };

    int initAll(const std::string &protocol, const std::string &device_name,
                size_t mount_segment_size = 1024 * 1024 * 16);  // Default 16MB

    uint64_t alloc_from_mem_pool(size_t size) { return 0; };

    int put(const std::string &key, std::span<const char> value,
            const ReplicateConfig &config = ReplicateConfig{});

    int register_buffer(void *buffer, size_t size);

    bool supports_external_buffer_registration() const {
        return client_ && client_->SupportsExternalBufferRegistration() &&
               !nof_runtime_.initiator;
    }

    int unregister_buffer(void *buffer);

    struct WritableBufferRegion {
        void *base{nullptr};
        size_t size{0};
        size_t offset{0};
    };

    std::optional<WritableBufferRegion> resolve_writable_buffer_region(
        void *buffer) const;

    /**
     * @brief Get object data directly into a pre-allocated buffer
     * @param key Key of the object to get
     * @param buffer Pointer to a writable Store buffer
     * @param size Size of the buffer
     * @return Number of bytes read on success, negative value on error
     * @note Direct RDMA reads require register_buffer() or the setup-time local
     * buffer. NVLink can read directly into an ordinary device allocation.
     */
    int64_t get_into(const std::string &key, void *buffer, size_t size);

    std::vector<std::vector<std::vector<int64_t>>> get_into_ranges(
        const std::vector<void *> &buffers,
        const std::vector<std::vector<std::string>> &all_keys,
        const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
        const QueryResultCache *query_result_cache = nullptr) override;

    // Memory replicas only; submit directly to the caller's registered buffer.
    std::vector<std::vector<std::vector<int64_t>>> get_into_ranges_direct(
        const std::vector<void *> &buffers,
        const std::vector<std::vector<std::string>> &all_keys,
        const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_sizes);

    // Read only from the supplied snapshot. Never re-query a key or renew a
    // lease: an expired snapshot fails with LEASE_EXPIRED.
    std::vector<std::vector<std::vector<int64_t>>>
    get_into_ranges_from_snapshot(
        const std::vector<void *> &buffers,
        const std::vector<std::vector<std::string>> &all_keys,
        const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
        const QueryResultCache &query_result_cache) override;

    /**
     * @brief Batch query object placement/lease metadata for later read reuse
     * @param keys Vector of keys to query
     * @return Vector of query results in the same order as keys
     */
    std::vector<tl::expected<QueryResult, ErrorCode>> batch_query(
        const std::vector<std::string> &keys) override;

    std::vector<int64_t> batch_get_into(const std::vector<std::string> &keys,
                                        const std::vector<void *> &buffers,
                                        const std::vector<size_t> &sizes);

    /**
     * @brief Get object data directly into pre-allocated buffers for multiple
     * keys
     * @param keys Vector of keys of the objects to get
     * @param all_buffers Vector of vectors of pointers to the pre-allocated
     * buffers
     * @param all_sizes Vector of vectors of sizes of the buffers
     * @param prefer_alloc_in_same_node Group exact-size memory replicas on
     * one segment into one transfer. A size mismatch stays on the per-key
     * path. Ascend and ascend_direct group even when this flag is false.
     * @return Vector of integers, where each element is the number of bytes
     * read on success, or a negative value on error
     * @note The buffer addresses must resolve to Store-managed registered
     * memory, either explicit register_buffer() regions or the setup-time local
     * buffer
     */
    std::vector<int> batch_get_into_multi_buffers(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        bool prefer_alloc_in_same_node);

    /**
     * @brief Put object data directly from a pre-allocated buffer
     * @param key Key of the object to put
     * @param buffer Pointer to Store-managed registered memory, either
     * explicitly registered with register_buffer() or inside the setup-time
     * local buffer
     * @param size Size of the data to put
     * @return 0 on success, negative value on error
     * @note The buffer address must resolve to Store-managed registered memory,
     * either an explicit register_buffer() region or the setup-time local
     * buffer
     */
    int put_from(const std::string &key, void *buffer, size_t size,
                 const ReplicateConfig &config = ReplicateConfig{});

    // Caller owns registration and keeps the source alive until return.
    int put_from_direct(const std::string &key, void *buffer, size_t size,
                        const ReplicateConfig &config = ReplicateConfig{});

    /**
     * @brief Put one object directly from a registered data buffer plus a
     * registered metadata buffer
     * @param key Key of the object to put
     * @param buffer Pointer to the registered data buffer
     * @param metadata_buffer Pointer to the registered metadata buffer
     * @param size Size of the data buffer in bytes
     * @param metadata_size Size of the metadata buffer in bytes
     * @param config Replication configuration
     * @return 0 on success, negative value on error
     */
    int put_from_with_metadata(
        const std::string &key, void *buffer, void *metadata_buffer,
        size_t size, size_t metadata_size,
        const ReplicateConfig &config = ReplicateConfig{});

    /**
     * @brief Put object data directly from pre-allocated buffers for multiple
     * keys (batch version)
     * @param keys Vector of keys of the objects to put
     * @param buffers Vector of pointers to the pre-allocated buffers
     * @param sizes Vector of sizes of the buffers
     * @param config Replication configuration
     * @return Vector of integers, where each element is 0 on success, or a
     * negative value on error
     * @note The buffer addresses must resolve to Store-managed registered
     * memory, either explicit register_buffer() regions or the setup-time local
     * buffer
     */

    std::vector<int> batch_put_from(
        const std::vector<std::string> &keys,
        const std::vector<void *> &buffers, const std::vector<size_t> &sizes,
        const ReplicateConfig &config = ReplicateConfig{});

    /**
     * @brief Put object data directly from multiple pre-allocated buffers for
     * multiple keys (batch version)
     * @param keys Vector of keys of the objects to put
     * @param all_buffers Vector of vectors of pointers to the multiple
     * pre-allocated buffers
     * @param all_sizes Vector of vectors of sizes of the multiple buffers
     * @param config Replication configuration
     * @return Vector of integers, where each element is 0 on success, or a
     * negative value on error
     * @note The buffer addresses must resolve to Store-managed registered
     * memory, either explicit register_buffer() regions or the setup-time local
     * buffer
     */
    std::vector<int> batch_put_from_multi_buffers(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const ReplicateConfig &config = ReplicateConfig{});
    std::vector<int> batch_put_from_multi_buffers(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const ReplicateConfig &config, bool stage_nonlocal);

    /**
     * @brief Multi-producer PiecePut entry point (zero-copy registered
     * buffers).
     * @see Client::BatchPut(std::span<const PutItem>, const ReplicateConfig&)
     *      for buffer lifetime, error-isolation, and mode-support contracts.
     */
    std::vector<int> batch_put(
        std::span<const Client::PutItem> items,
        const ReplicateConfig &config = ReplicateConfig{}) override;

    std::vector<int> batch_get_session_start(
        const std::vector<std::string> &keys) override;

    std::vector<int> batch_get_into_multi_buffer_ranges(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const std::vector<std::vector<size_t>> &all_src_offsets) override;

    int batch_get_session_end(const std::vector<std::string> &keys) override;

    std::vector<int> batch_put_session_start(
        const std::vector<std::string> &keys, const std::vector<size_t> &sizes,
        const ReplicateConfig &config = ReplicateConfig{}) override;

    std::vector<int> batch_put_from_multi_buffer_ranges(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const std::vector<std::vector<size_t>> &all_dst_offsets) override;

    std::vector<int> batch_put_session_end(
        const std::vector<std::string> &keys) override;

    std::vector<int> batch_put_session_revoke(
        const std::vector<std::string> &keys) override;

    // Session metadata and pointers are scoped to the calling DummyClient.
    std::vector<int> batch_get_session_start_dummy_helper(
        const std::vector<std::string> &keys, const UUID &client_id);
    int batch_get_session_end_dummy_helper(const std::vector<std::string> &keys,
                                           const UUID &client_id);
    std::vector<int> batch_put_session_start_dummy_helper(
        const std::vector<std::string> &keys, const std::vector<size_t> &sizes,
        const ReplicateConfig &config, const UUID &client_id);
    std::vector<int> finish_dummy_put_sessions(
        const std::vector<std::string> &keys, const UUID &client_id,
        bool commit);
    std::vector<int> execute_dummy_session_ranges(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<uint64_t>> &addresses,
        const std::vector<std::vector<size_t>> &sizes,
        const std::vector<std::vector<size_t>> &offsets, int32_t device_id,
        const UUID &client_id, bool is_write);

    int put_parts(const std::string &key,
                  std::vector<std::span<const char>> values,
                  const ReplicateConfig &config = ReplicateConfig{});

    int put_batch(const std::vector<std::string> &keys,
                  const std::vector<std::span<const char>> &values,
                  const ReplicateConfig &config = ReplicateConfig{});

    int upsert(const std::string &key, std::span<const char> value,
               const ReplicateConfig &config = ReplicateConfig{});

    int upsert_from(const std::string &key, void *buffer, size_t size,
                    const ReplicateConfig &config = ReplicateConfig{});
    std::vector<int> batch_upsert_from(
        const std::vector<std::string> &keys,
        const std::vector<void *> &buffers, const std::vector<size_t> &sizes,
        const ReplicateConfig &config = ReplicateConfig{});

    std::vector<int> batch_upsert_from_multi_buffers(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const ReplicateConfig &config = ReplicateConfig{});
    std::vector<int> batch_upsert_from_multi_buffers(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const ReplicateConfig &config, bool stage_nonlocal);

    int upsert_parts(const std::string &key,
                     std::vector<std::span<const char>> values,
                     const ReplicateConfig &config = ReplicateConfig{});

    int upsert_batch(const std::vector<std::string> &keys,
                     const std::vector<std::span<const char>> &values,
                     const ReplicateConfig &config = ReplicateConfig{});

    [[nodiscard]] std::string get_hostname() const;

    /**
     * @brief Get a buffer containing the data for a key
     * @param key Key to get data for
     * @return std::shared_ptr<BufferHandle> Buffer containing the data, or
     * nullptr if error
     */
    std::shared_ptr<BufferHandle> get_buffer(const std::string &key);

    /**
     * @brief Get buffers containing the data for multiple keys (batch version)
     * @param keys Vector of keys to get data for
     * @return Vector of std::shared_ptr<BufferHandle> buffers containing the
     * data, or nullptr for each key if error
     */
    std::vector<std::shared_ptr<BufferHandle>> batch_get_buffer(
        const std::vector<std::string> &keys);

    int remove(const std::string &key, bool force = false);

    long removeByRegex(const std::string &str, bool force = false);

    long removeByPrefixes(const std::vector<std::string> &prefixes,
                          bool force = false);

    long removeAll(bool force = false);

    std::vector<int> batchRemove(const std::vector<std::string> &keys,
                                 bool force = false);

    int tearDownAll();

    // Test-only seam: when set, setup_internal() builds the NoF runtime from
    // this factory instead of CreateNofRuntime(). Not thread-safe; set before
    // setup and reset (pass nullptr) after the test.
    static void SetNofRuntimeFactoryForTesting(
        std::function<NofRuntime()> factory);

    // Test-only seam: when set, unregister_buffer_internal() calls this hook
    // instead of Client::unregisterLocalMemory, so a test can replay a TE
    // failure sequence (e.g. partial deregistration failure followed by
    // NOT_REGISTERED) that TCP cannot produce. Not thread-safe; reset (pass
    // nullptr) after the test.
    static void SetTeUnregisterHookForTesting(
        std::function<tl::expected<void, ErrorCode>(void *)> hook);

    int health_check() override;

    /**
     * @brief Check if an object exists
     * @param key Key to check
     * @return 1 if exists, 0 if not exists, -1 if error
     */
    int isExist(const std::string &key);

    /**
     * @brief Check if multiple objects exist
     * @param keys Vector of keys to check
     * @return Vector of existence results: 1 if exists, 0 if not exists, -1 if
     * error
     */
    std::vector<int> batchIsExist(const std::vector<std::string> &keys);

    WeightRpcResult<WeightRevisionMetadata> begin_weight_import(
        const BeginWeightImportRequest &request) override;
    WeightRpcResult<WeightRevisionMetadata> commit_weight_import(
        const CommitWeightImportRequest &request) override;
    WeightRpcResult<WeightRevisionMetadata> abort_weight_import(
        const AbortWeightImportRequest &request) override;
    WeightRpcResult<WeightRevisionView> get_weight_revision(
        const GetWeightRevisionRequest &request) override;
    WeightRpcResult<ListWeightRevisionsResponse> list_weight_revisions(
        const ListWeightRevisionsRequest &request) override;
    WeightRpcResult<WeightRevisionLease> acquire_weight_revision_lease(
        const AcquireWeightRevisionLeaseRequest &request) override;
    WeightRpcResult<WeightRevisionLease> renew_weight_revision_lease(
        const RenewWeightRevisionLeaseRequest &request) override;
    WeightRpcResult<void> release_weight_revision_lease(
        const ReleaseWeightRevisionLeaseRequest &request) override;
    WeightRpcResult<WeightResidencyOperation> start_weight_residency_operation(
        const StartWeightResidencyOperationRequest &request) override;
    WeightRpcResult<WeightResidencyOperation> query_weight_operation(
        const QueryWeightOperationRequest &request) override;
    WeightRpcResult<WeightRevisionMetadata> delete_weight_revision(
        const DeleteWeightRevisionRequest &request) override;

    /**
     * @brief Point-in-time existence check that grants no read lease
     * @param key Key to check
     * @return 1 if exists, 0 if not exists, -1 if error. The object may
     * still be evicted before a subsequent get.
     */
    int probeKey(const std::string &key);

    /**
     * @brief Probe multiple objects, optionally leasing the last complete
     * candidate.
     * @param keys Vector of keys to check
     * @return Per-key existence results. LastHitOnly leases the last all-1
     * candidate. Negative values indicate errors.
     */
    std::vector<int> batchProbeKey(const std::vector<std::string> &keys,
                                   const GrantLeasePolicy &policy = {});

    /**
     * @brief isExist / batchIsExist with options. With
     * ExistOptions.prefetch_to_memory and enable_ssd_prefetch configured,
     * existing keys that turn out SSD-only get a best-effort asynchronous
     * SSD->DRAM promotion so a later get() can hit DRAM. The synchronous
     * path does no extra RPC (a throttle dedup plus a thread-pool enqueue).
     */
    int isExist(const std::string &key, const ExistOptions &options) override;
    std::vector<int> batchIsExist(const std::vector<std::string> &keys,
                                  const ExistOptions &options) override;

    /**
     * @brief Get the size of an object
     * @param key Key of the object
     * @return Size of the object in bytes, or -1 if error or object doesn't
     * exist
     */
    int64_t getSize(const std::string &key);

    /**
     * @brief Create a copy task to replicate an object's data to target
     * segments
     * @param key Object key
     * @param targets Target segments
     * @return tl::expected<UUID, ErrorCode> Task ID on success, ErrorCode on
     * failure
     */
    tl::expected<UUID, ErrorCode> create_copy_task(
        const std::string &key, const std::vector<std::string> &targets);

    /**
     * @brief Create a move task to move an object's replica from source segment
     * to target segment
     * @param key Object key
     * @param source Source segment
     * @param target Target segment
     * @return tl::expected<UUID, ErrorCode> Task ID on success, ErrorCode on
     * failure
     */
    tl::expected<UUID, ErrorCode> create_move_task(const std::string &key,
                                                   const std::string &source,
                                                   const std::string &target);

    /**
     * @brief Query a task by task id
     * @param task_id Task ID to query
     * @return tl::expected<QueryTaskResponse, ErrorCode> Task basic info
     * on success, ErrorCode on failure
     */
    tl::expected<QueryTaskResponse, ErrorCode> query_task(const UUID &task_id);

    tl::expected<UUID, ErrorCode> create_drain_job(
        const CreateDrainJobRequest &request) override;

    tl::expected<UUID, ErrorCode> create_timed_drain_job(
        const CreateDrainJobRequest &request, uint64_t timeout_ms) override;

    tl::expected<QueryJobResponse, ErrorCode> query_drain_job(
        const UUID &job_id) override;

    tl::expected<void, ErrorCode> cancel_drain_job(const UUID &job_id) override;

    tl::expected<ListDrainJobsResponse, ErrorCode> list_drain_jobs(
        const DrainJobListRequest &request) override;

    tl::expected<ListTasksResponse, ErrorCode> list_tasks(
        const TaskListRequest &request) override;

    tl::expected<void, ErrorCode> cancel_task(const UUID &task_id) override;

    // Hot cache acquire: returns (offset, size) within the shm region.
    // Increments ref_count to prevent eviction.
    tl::expected<std::tuple<uint64_t, size_t>, ErrorCode> acquire_hot_cache(
        const std::string &key);

    // Hot cache release: decrements ref_count after dummy is done reading.
    tl::expected<void, ErrorCode> release_hot_cache(const std::string &key);

    // Batch hot cache acquire: returns vector of (offset, size).
    // SIZE_MAX offset indicates cache miss for that key.
    std::vector<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>>
    batch_acquire_hot_cache(const std::vector<std::string> &keys);

    // Batch hot cache release.
    tl::expected<void, ErrorCode> batch_release_hot_cache(
        const std::vector<std::string> &keys);

    // Allocator-backed buffer acquire: allocates + fills, keeps handle alive.
    // Returns (dummy_addr, size).
    tl::expected<std::tuple<uint64_t, size_t>, ErrorCode> acquire_buffer_dummy(
        const std::string &key, const UUID &client_id);

    // Allocator-backed buffer release: frees the handle held by acquire.
    tl::expected<void, ErrorCode> release_buffer_dummy(uint64_t dummy_addr,
                                                       const UUID &client_id);

    // Batch allocator-backed buffer acquire.
    // Returns vector of (dummy_addr, size) per key.
    std::vector<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>>
    batch_acquire_buffer_dummy(const std::vector<std::string> &keys,
                               const UUID &client_id);

    tl::expected<std::tuple<uint64_t, size_t>, ErrorCode> allocate_buffer_dummy(
        size_t size, const UUID &client_id);

    tl::expected<void, ErrorCode> put_dummy_helper(
        const std::string &key, std::span<const char> value,
        const ReplicateConfig &config, const UUID &client_id);

    tl::expected<void, ErrorCode> upsert_dummy_helper(
        const std::string &key, std::span<const char> value,
        const ReplicateConfig &config, const UUID &client_id);

    tl::expected<void, ErrorCode> upsert_parts_dummy_helper(
        const std::string &key, std::vector<std::span<const char>> values,
        const ReplicateConfig &config, const UUID &client_id);

    tl::expected<void, ErrorCode> upsert_from_dummy_helper(
        const std::string &key, uint64_t dummy_buffer, size_t size,
        const ReplicateConfig &config, const UUID &client_id);

    std::vector<tl::expected<void, ErrorCode>> batch_upsert_from_dummy_helper(
        const std::vector<std::string> &keys,
        const std::vector<uint64_t> &dummy_buffers,
        const std::vector<size_t> &sizes, const ReplicateConfig &config,
        const UUID &client_id);

    tl::expected<void, ErrorCode> upsert_batch_dummy_helper(
        const std::vector<std::string> &keys,
        const std::vector<std::span<const char>> &values,
        const ReplicateConfig &config, const UUID &client_id);

    tl::expected<void, ErrorCode> put_batch_dummy_helper(
        const std::vector<std::string> &keys,
        const std::vector<std::span<const char>> &values,
        const ReplicateConfig &config, const UUID &client_id);

    tl::expected<void, ErrorCode> put_parts_dummy_helper(
        const std::string &key, std::vector<std::span<const char>> values,
        const ReplicateConfig &config, const UUID &client_id);

    async_simple::coro::Lazy<std::vector<tl::expected<int64_t, ErrorCode>>>
    batch_get_into_dummy_helper(const std::vector<std::string> &keys,
                                const std::vector<uint64_t> &buffers,
                                const std::vector<size_t> &sizes,
                                int32_t device_id, const UUID &client_id);

    std::vector<tl::expected<void, ErrorCode>> batch_put_from_dummy_helper(
        const std::vector<std::string> &keys,
        const std::vector<uint64_t> &dummy_buffers,
        const std::vector<size_t> &sizes, const ReplicateConfig &config,
        int32_t device_id, const UUID &client_id);

    std::vector<tl::expected<void, ErrorCode>>
    batch_put_from_multi_buffers_dummy_helper(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const ReplicateConfig &config, int32_t device_id,
        const UUID &client_id);

    std::vector<tl::expected<void, ErrorCode>> batch_put_dummy_helper(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const std::vector<PieceTarget> &targets, const ReplicateConfig &config,
        int32_t device_id, const UUID &client_id);

    std::vector<tl::expected<void, ErrorCode>>
    batch_put_from_cuda_ipc_dummy_helper(
        const std::vector<CudaIpcWriteRequest> &requests,
        const ReplicateConfig &config, const UUID &client_id);

    std::vector<tl::expected<void, ErrorCode>>
    batch_upsert_from_cuda_ipc_dummy_helper(
        const std::vector<CudaIpcWriteRequest> &requests,
        const ReplicateConfig &config, const UUID &client_id);

    std::vector<tl::expected<int64_t, ErrorCode>>
    batch_get_into_cuda_ipc_dummy_helper(
        const std::vector<CudaIpcReadRequest> &requests, const UUID &client_id);

    std::vector<tl::expected<void, ErrorCode>>
    batch_upsert_from_multi_buffers_dummy_helper(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const ReplicateConfig &config, int32_t device_id,
        const UUID &client_id);

    std::vector<tl::expected<int64_t, ErrorCode>>
    batch_get_into_multi_buffers_dummy_helper(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        bool prefer_alloc_in_same_node, int32_t device_id,
        const UUID &client_id);

    tl::expected<int64_t, ErrorCode> get_into_range_shm_helper(
        const std::string &key, uint64_t buffer, size_t dst_offset,
        size_t src_offset, size_t size, bool size_is_buffer_capacity,
        bool verify_checksum, const UUID &client_id);

    std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>
    get_into_ranges_shm_helper(
        const std::vector<uint64_t> &dummy_buffers,
        const std::vector<std::vector<std::string>> &all_keys,
        const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
        const std::map<std::string, CachedQueryResultResponse>
            &cached_query_results,
        int32_t device_id, const UUID &client_id);

    std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>
    get_into_ranges_staged_shm_helper(
        const std::vector<uint64_t> &dummy_buffers,
        const std::vector<size_t> &dummy_buffer_sizes,
        const std::vector<std::vector<std::string>> &all_keys,
        const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
        const std::map<std::string, CachedQueryResultResponse>
            &cached_query_results,
        int32_t device_id, const UUID &client_id);

    // Share mem management for dummy client
    // Modified: map_shm_internal now takes fd instead of just name
    tl::expected<void, ErrorCode> map_shm_internal(int fd,
                                                   uint64_t shm_base_addr,
                                                   size_t shm_size,
                                                   bool is_local_buffer,
                                                   const UUID &client_id);
    tl::expected<void, ErrorCode> map_shm_internal_with_device(
        int fd, uint64_t shm_base_addr, size_t shm_size, bool is_local_buffer,
        int32_t physical_device_id, const UUID &client_id);

    tl::expected<void, ErrorCode> unmap_shm_internal(const UUID &client_id);

    tl::expected<void, ErrorCode> ascend_shm_internal(
        uint64_t dummy_base_addr, size_t vmm_size, bool is_local_buffer,
        const std::string &shareable_handle_bytes, int32_t device_id,
        const UUID &client_id);

    tl::expected<void, ErrorCode> ascend_ipc_shm_internal(
        uint64_t dummy_base_addr, size_t mem_size, bool is_local_buffer,
        const std::string &ipc_key_bytes, int32_t device_id,
        const UUID &client_id);

    tl::expected<void, ErrorCode> ascend_unmap_shm_internal(
        const UUID &client_id);

    tl::expected<bool, ErrorCode> is_shm_mapped_internal(
        uint64_t dummy_base_addr, const UUID &client_id);

    tl::expected<void, ErrorCode> unregister_shm_buffer_internal(
        uint64_t dummy_base_addr, const UUID &client_id);

    // Internal versions that return tl::expected
    tl::expected<void, ErrorCode> service_ready_internal() { return {}; }

    tl::expected<void, ErrorCode> setup_internal(
        const std::string &local_hostname, const std::string &metadata_server,
        size_t global_segment_size = 1024 * 1024 * 16,
        size_t local_buffer_size = 1024 * 1024 * 16,
        const std::string &protocol = "tcp",
        const std::string &rdma_devices = "",
        const std::string &master_server_addr = "127.0.0.1:50051",
        const std::shared_ptr<TransferEngine> &transfer_engine = nullptr,
        const std::string &ipc_socket_path = "", int local_rpc_port = 50052,
        bool enable_ssd_offload = false, bool start_offload_rpc_server = false,
        const std::string &ssd_offload_path = "",
        const std::string &tenant_id = "default",
        bool enable_client_http_server = false,
        int client_http_port = DEFAULT_CLIENT_HTTP_PORT,
        bool enable_embedded_master = false, bool enable_ssd_prefetch = false,
        int64_t ssd_prefetch_cooldown_sec = DEFAULT_SSD_PREFETCH_COOLDOWN_SEC,
        int64_t ssd_prefetch_dedup_ttl_sec =
            DEFAULT_SSD_PREFETCH_DEDUP_TTL_SEC);

    // Overload that accepts a configuration dictionary
    tl::expected<void, ErrorCode> setup_internal(const ConfigDict &config);

    tl::expected<void, ErrorCode> initAll_internal(
        const std::string &protocol, const std::string &device_name,
        size_t mount_segment_size = 1024 * 1024 * 16);

    tl::expected<void, ErrorCode> unregister_buffer_internal(void *buffer);

    tl::expected<void, ErrorCode> put_internal(
        const std::string &key, std::span<const char> value,
        const ReplicateConfig &config = ReplicateConfig{},
        const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator =
            nullptr);

    tl::expected<void, ErrorCode> register_buffer_internal(void *buffer,
                                                           size_t size);

    struct RangedReadMetadata {
        QueryResult query_result;
        Replica::Descriptor replica;
        uint64_t total_size;
    };

    tl::expected<RangedReadMetadata, ErrorCode>
    build_ranged_read_metadata_from_query_result(
        const std::string &key,
        tl::expected<QueryResult, ErrorCode> query_result);

    tl::expected<RangedReadMetadata, ErrorCode> resolve_ranged_read_metadata(
        const std::string &key,
        const QueryResultCache *query_result_cache = nullptr,
        bool allow_query_refresh = true);

    tl::expected<int64_t, ErrorCode> execute_ranged_read(
        const std::string &key, void *buffer, size_t dst_offset,
        size_t src_offset, size_t size, const RangedReadMetadata &metadata,
        bool size_is_buffer_capacity, bool verify_checksum);

    tl::expected<int64_t, ErrorCode> get_into_range_internal(
        const std::string &key, void *buffer, size_t dst_offset,
        size_t src_offset, size_t size, bool size_is_buffer_capacity,
        bool verify_checksum);

    std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>
    get_into_ranges_internal(
        const std::vector<void *> &buffers,
        const std::vector<std::vector<std::string>> &all_keys,
        const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
        const std::vector<size_t> *buffer_capacities = nullptr,
        const QueryResultCache *query_result_cache = nullptr,
        bool allow_query_refresh = true, bool direct_only = false);

    std::vector<tl::expected<int64_t, ErrorCode>> batch_get_into_internal(
        const std::vector<std::string> &keys,
        const std::vector<void *> &buffers, const std::vector<size_t> &sizes,
        bool stage_nof_device_reads = false);

    using LocalDiskOffloadObjects =
        std::unordered_map<std::string, std::vector<Slice>>;
    using LocalDiskOffloadReader = std::function<tl::expected<void, ErrorCode>(
        const std::string &, LocalDiskOffloadObjects &)>;

    // Dependency-injected overload used to verify routing decisions without
    // requiring multiple live SSD offload servers. An empty local_disk_reader
    // reads from the owners (batch_get_into_offload_object_internal).
    std::vector<tl::expected<int64_t, ErrorCode>> batch_get_into_internal(
        const std::vector<std::string> &keys,
        const std::vector<void *> &buffers, const std::vector<size_t> &sizes,
        const std::vector<tl::expected<QueryResult, ErrorCode>> &query_results,
        const LocalDiskOffloadReader &local_disk_reader,
        bool stage_nof_device_reads = false);

    std::vector<tl::expected<int64_t, ErrorCode>>
    batch_get_into_multi_buffers_internal(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        bool prefer_alloc_in_same_node, bool stage_nof_device_reads = false);

    // Demand-side kick, shared by all get paths: a get headed for LOCAL_DISK
    // fires one promotion attempt for those keys (best-effort, non-blocking,
    // one dedup lookup + one pool enqueue; no RPC on the caller's thread).
    // ignore_cooldown bypasses only this client's throttle backoff — never a
    // master-side gate (the in-flight cap, holder check, and dedup TTL still
    // apply). No-op unless enable_ssd_prefetch_ and the prefetcher is set up.
    void KickPrefetchForDiskHeadedKeys(
        const std::vector<std::string> &keys,
        const std::vector<tl::expected<QueryResult, ErrorCode>> &query_results,
        const std::unordered_set<std::string> &local_endpoints);

    tl::expected<void, ErrorCode> put_from_internal(
        const std::string &key, void *buffer, size_t size,
        const ReplicateConfig &config = ReplicateConfig{});

    tl::expected<void, ErrorCode> upsert_internal(
        const std::string &key, std::span<const char> value,
        const ReplicateConfig &config = ReplicateConfig{},
        std::shared_ptr<ClientBufferAllocator> client_buffer_allocator =
            nullptr);

    tl::expected<void, ErrorCode> upsert_from_internal(
        const std::string &key, void *buffer, size_t size,
        const ReplicateConfig &config = ReplicateConfig{});
    std::vector<tl::expected<void, ErrorCode>> batch_upsert_from_internal(
        const std::vector<std::string> &keys,
        const std::vector<void *> &buffers, const std::vector<size_t> &sizes,
        const ReplicateConfig &config = ReplicateConfig{});

    std::vector<tl::expected<void, ErrorCode>>
    batch_upsert_from_multi_buffers_internal(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const ReplicateConfig &config = ReplicateConfig{},
        bool stage_nonlocal = false);

    tl::expected<void, ErrorCode> upsert_parts_internal(
        const std::string &key, std::vector<std::span<const char>> values,
        const ReplicateConfig &config = ReplicateConfig{},
        std::shared_ptr<ClientBufferAllocator> client_buffer_allocator =
            nullptr);

    tl::expected<void, ErrorCode> upsert_batch_internal(
        const std::vector<std::string> &keys,
        const std::vector<std::span<const char>> &values,
        const ReplicateConfig &config = ReplicateConfig{},
        std::shared_ptr<ClientBufferAllocator> client_buffer_allocator =
            nullptr);

    std::vector<tl::expected<void, ErrorCode>> batch_put_from_internal(
        const std::vector<std::string> &keys,
        const std::vector<void *> &buffers, const std::vector<size_t> &sizes,
        const ReplicateConfig &config = ReplicateConfig{});

    std::vector<tl::expected<void, ErrorCode>>
    batch_put_from_multi_buffers_internal(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const ReplicateConfig &config = ReplicateConfig{},
        bool stage_nonlocal = false);

    tl::expected<void, ErrorCode> put_parts_internal(
        const std::string &key,
        const std::vector<std::span<const char>> &values,
        const ReplicateConfig &config = ReplicateConfig{},
        const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator =
            nullptr);

    tl::expected<void, ErrorCode> put_batch_internal(
        const std::vector<std::string> &keys,
        const std::vector<std::span<const char>> &values,
        const ReplicateConfig &config = ReplicateConfig{},
        const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator =
            nullptr);

    tl::expected<void, ErrorCode> remove_internal(const std::string &key,
                                                  bool force = false);

    tl::expected<long, ErrorCode> removeByRegex_internal(const std::string &str,
                                                         bool force = false);

    tl::expected<int64_t, ErrorCode> removeAll_internal(bool force = false);

    std::vector<tl::expected<void, ErrorCode>> batchRemove_internal(
        const std::vector<std::string> &keys, bool force = false);

    tl::expected<void, ErrorCode> tearDownAll_internal(
        bool final_teardown = false);

    // Idempotently releases this client's NoF registrations for all recorded
    // user buffers; failures keep their records and latch
    // nof_buffer_cleanup_failed_.
    ErrorCode CleanupNofRegisteredBuffers();

    tl::expected<bool, ErrorCode> isExist_internal(const std::string &key);

    // Additive RPCs keep the legacy exist wire signatures unchanged.
    tl::expected<bool, ErrorCode> isExistWithOptions_internal(
        const std::string &key, const ExistOptions &options);

    std::vector<tl::expected<bool, ErrorCode>> batchIsExistWithOptions_internal(
        const std::vector<std::string> &keys, const ExistOptions &options);

    std::vector<tl::expected<bool, ErrorCode>> batchIsExist_internal(
        const std::vector<std::string> &keys);

    tl::expected<bool, ErrorCode> probeKey_internal(const std::string &key);

    std::vector<tl::expected<bool, ErrorCode>> batchProbeKey_internal(
        const std::vector<std::string> &keys, const GrantLeasePolicy &policy);

    tl::expected<int64_t, ErrorCode> getSize_internal(const std::string &key);

    // Whether a failed LOCAL_DISK read was healed: the owner proved the
    // backing file gone and the replica was evicted (kEvicted), the file is
    // actually present so the failure was transient (kPresent), or nothing
    // could be determined (kUnknown).
    enum class DiskReadHealResult { kEvicted, kPresent, kUnknown };

    // Read-side counterpart of the Put-path heal: ask the (possibly remote)
    // replica owner over the offload RPC to verify the backing file; the
    // owner evicts its own replica when the file is proven gone (the master
    // scopes LOCAL_DISK eviction to the owning client). A present or
    // undetermined answer never evicts. resolved_tenant_id is the tenant scope
    // the master resolved for the query that produced this replica, forwarded
    // to the owner so it probes and evicts under the exact write scope.
    DiskReadHealResult heal_disk_replica_for_read(
        const std::string &key, const Replica::Descriptor &local_disk_replica,
        const std::optional<std::string> &resolved_tenant_id = std::nullopt);

    std::shared_ptr<BufferHandle> get_buffer_internal(
        const std::string &key,
        const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator =
            nullptr,
        bool heal_dangling_disk_replica = true);

    std::vector<std::shared_ptr<BufferHandle>> batch_get_buffer_internal(
        const std::vector<std::string> &keys,
        const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator =
            nullptr,
        // The dangling-replica heal retry calls back into this function;
        // it passes false here so a replica whose file exists but keeps
        // failing to read surfaces its error instead of recursing forever.
        bool heal_dangling_disk_replica = true);

    std::map<std::string, std::vector<Replica::Descriptor>>
    batch_get_replica_desc(const std::vector<std::string> &keys);
    std::vector<CachedQueryResultResponse> batch_get_query_results(
        const std::vector<std::string> &keys);
    std::vector<Replica::Descriptor> get_replica_desc(const std::string &key);

    std::vector<std::string> batch_replica_clear(
        const std::vector<std::string> &keys,
        const std::string &segment_name = "") override;

    tl::expected<PingResponse, ErrorCode> ping(const UUID &client_id);
    tl::expected<std::pair<UUID, PingResponse>, ErrorCode>
    ping_persistent_dummy(const UUID &client_id, bool establish_context);

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> cold_write_begin(
        const ColdWriteRequest &request);
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> cold_write_chunk(
        const ColdWriteChunk &chunk);
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> cold_write_cancel(
        const ColdWriteRequest &request);
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> cold_write_finish(
        const ColdWriteRequest &request);
    tl::expected<void, ErrorCode> TransferColdRanges(
        const ColdWriteRequest &request, const std::string &endpoint,
        const std::vector<Slice> &slices, const std::vector<uint64_t> &offsets);
    tl::expected<void, ErrorCode> WriteColdObject(
        const std::string &key, const Replica::Descriptor &replica,
        const std::vector<Slice> &slices, std::optional<uint64_t> checksum);

    async_simple::coro::Lazy<
        tl::expected<BatchGetOffloadObjectResponse, ErrorCode>>
    batch_get_offload_object(const std::vector<std::string> &keys,
                             const std::vector<int64_t> &sizes);

    async_simple::coro::Lazy<
        tl::expected<BatchGetOffloadObjectResponse, ErrorCode>>
    batch_get_offload_object_ranges(const std::vector<std::string> &keys,
                                    const std::vector<int64_t> &offsets,
                                    const std::vector<int64_t> &sizes,
                                    const std::vector<int64_t> &object_sizes);

    /**
     * @brief Releases buffer associated with a specific batch_id.
     * Called by remote client after transfer completion.
     * @param batch_id The unique identifier of the batch to release
     * @return true if batch was found and released, false otherwise
     */
    bool release_offload_buffer(uint64_t batch_id);

    /**
     * @brief RPC handler: a remote requester asks this node (the LOCAL_DISK
     * holder) to prefetch-promote the given keys into DRAM. Best-effort and
     * asynchronous; returns false when prefetch is disabled or SSD offload
     * is not set up here.
     */
    bool prefetch_offload_object(const std::vector<std::string> &keys,
                                 const std::vector<int64_t> &sizes,
                                 const std::string &tenant_id);

    /**
     * @brief Verifies each key's backing offload file on this (the replica
     * owner's) disk and evicts this client's own replica when the file is
     * proven gone. Called by a reader over the offload RPC when a read failed
     * against one of this client's LOCAL_DISK replicas; the eviction has to
     * happen here because the master scopes replica eviction to the owning
     * client.
     * @param request The reader's tenant (the write path scopes offload
     * files by the object's recorded tenant, which the reader necessarily
     * shares) and the object keys to verify
     * @return Per-key tri-state in request order (present, evicted,
     * undetermined)
     */
    async_simple::coro::Lazy<tl::expected<VerifyDiskReplicaResponse, ErrorCode>>
    verify_disk_replica(const VerifyDiskReplicaRequest &request);

    /**
     * @brief Retrieves multiple stored objects from a remote service.
     * @param target_rpc_service_addr Address of the remote RPC service (e.g.,
     "ip:port").

     */
    struct OffloadReadRange {
        uint64_t source_offset;
        int64_t object_size;
    };

    // chunk_of_split_read: logs the per-call timing at VLOG(1) instead of
    // INFO, because read_local_disk_objects logs one summary per owner read.
    tl::expected<void, ErrorCode> batch_get_into_offload_object_internal(
        const std::string &target_rpc_service_addr,
        std::unordered_map<std::string, std::vector<Slice>> &objects,
        const OffloadReadRange *read_range = nullptr,
        bool chunk_of_split_read = false);

    // Whether a key's master lease has expired (IsLocalDiskMasterLeaseExpired
    // on the key's query result). Called concurrently from the threads of one
    // chunked read.
    using LocalDiskLeaseCheck = std::function<bool(const std::string &)>;

    struct LocalDiskReadResult {
        // Keys that were not read, or whose master lease had expired when
        // their chunk was read, with their error; empty when every key was
        // read.
        std::unordered_map<std::string, ErrorCode> failed_keys;
        // The read was split into chunks, and the master lease of every key
        // not in failed_keys was checked right after its own chunk was read.
        // Callers then skip their own lease recheck: it would also fail keys
        // that were read before a later chunk took the batch past its lease.
        bool lease_checked = false;
    };

    // Reads the LOCAL_DISK objects of one owner for a batch get. A read
    // larger than offload_read_chunk_config_.chunk_bytes is split into
    // chunks, each its own read_chunk call (owner RPC + transfer + release),
    // with chunk_concurrency in flight, and lease_expired is checked for each
    // key right after its chunk is read (#5228); see offload_read_scheduler.h.
    // An unsplit read is one read_chunk call, as before chunking, and leaves
    // the lease recheck to the caller. read_chunk defaults to
    // batch_get_into_offload_object_internal.
    LocalDiskReadResult read_local_disk_objects(
        const std::string &endpoint, LocalDiskOffloadObjects &objects,
        const LocalDiskLeaseCheck &lease_expired,
        const LocalDiskOffloadReader *read_chunk = nullptr);

    // Read when the client is created (MOONCAKE_OFFLOAD_READ_CHUNK_BYTES,
    // MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY).
    OffloadReadChunkConfig offload_read_chunk_config_ =
        OffloadReadChunkConfig::FromEnvironment();

    // Owner restore for LOCAL_DISK: RPC batch_get_offload_object or
    // BatchGetLocal. Callers copy out of the restored arena (sequential
    // BatchGetOffloadObject or session BatchTransferReadOffloadRanges) while
    // the returned lease is alive; the destructor releases the owner buffer.
    // allow_pinned: sequential memcpy may restore into the unregistered pinned
    // arena. Session scatter is TE-only, so it must pass false and land in the
    // owner's registered client buffer.
    class OffloadRestoreLease;
    tl::expected<std::unique_ptr<OffloadRestoreLease>, ErrorCode>
    restore_offload_objects(
        const std::string &target_rpc_service_addr,
        const std::vector<std::string> &keys,
        const std::vector<int64_t> &restore_sizes,
        const std::unordered_map<std::string, std::vector<Slice>> &objects,
        bool allow_pinned = true,
        const std::vector<int64_t> *value_offsets = nullptr,
        const std::vector<int64_t> *object_sizes = nullptr);

    bool can_use_pinned_restore_arena(
        const FileStorage *storage, const std::string &target_rpc_service_addr,
        const std::unordered_map<std::string, std::vector<Slice>> &objects)
        const;

    int64_t get_offload_rpc_read_count() const {
        return offload_rpc_read_count_.load(std::memory_order_relaxed);
    }

    /**
     * @brief Mount a shared memory file region and return segment ids.
     *        Protocols with a registration limit split larger regions into
     *        multiple chunks. RealClient will open(path) + mmap internally
     *        for each chunk.
     */
    int mountSegment(const std::string &path, size_t offset, size_t size,
                     const std::string &protocol, const std::string &location,
                     std::vector<std::string> &out_segment_ids);

    /**
     * @brief Mount a caller-owned buffer, such as device memory lent by an
     *        inference engine, and return segment ids. Protocols with a
     *        registration limit split larger buffers. The caller keeps the
     *        buffer alive until unmountSegment() returns for every id.
     */
    int mountSegment(void *buffer, size_t size, const std::string &protocol,
                     const std::string &location,
                     std::vector<std::string> &out_segment_ids);

    /**
     * @brief Unmount segments by their ids and clean up local mmap/fd.
     * @param grace_period_seconds 0 = immediate unmount (legacy behavior).
     *        Caller-owned buffers reject a positive grace period, since the
     *        caller would free them while the store may still read them.
     */
    int unmountSegment(const std::vector<std::string> &segment_ids,
                       uint64_t grace_period_seconds = 0);

    /**
     * @brief Allocate memory internally and mount segments to master.
     *        Protocols with a registration limit split larger regions.
     *        Memory is allocated via allocate_buffer_allocator_memory.
     *        The actual allocated size (aligned up to Slab::kSize) is written
     *        to out_allocated_size if non-null.
     */
    int allocateAndMountSegment(size_t size, const std::string &protocol,
                                const std::string &location,
                                std::vector<std::string> &out_segment_ids,
                                size_t *out_allocated_size = nullptr);

    /**
     * @brief Unmount segments by their ids and free locally allocated memory.
     * @param grace_period_seconds 0 = immediate unmount (legacy behavior).
     */
    int unmountAndFreeSegment(const std::vector<std::string> &segment_ids,
                              uint64_t grace_period_seconds = 0);

    /**
     * @brief Deregister this store's disk tier from the master and wait out a
     * grace period, so a planned shutdown stops being advertised as an owner
     * of offloaded keys before it stops serving them. No-op when SSD offload
     * is not enabled on this client.
     */
    int drainLocalDiskSegment(uint64_t grace_period_seconds = 0);

    struct MountedSegmentRecord {
        void *mmap_base = nullptr;
        size_t size = 0;
        std::string path;
        // A caller-owned buffer has no mapping for the store to release.
        bool caller_owned = false;
    };

    struct AllocatedSegmentRecord {
        void *base = nullptr;
        size_t size = 0;
        std::string protocol;
        std::shared_ptr<RegisteredPinnedRegion> pinned_region;
    };

    void FreeAllocatedStoreSegment(AllocatedSegmentRecord &record);

    std::vector<tl::expected<void, ErrorCode>>
    batch_write_from_cuda_ipc_dummy_helper(
        const std::vector<CudaIpcWriteRequest> &requests,
        const ReplicateConfig &config, const UUID &client_id, bool is_upsert);

    std::unique_ptr<AutoPortBinder> port_binder_ = nullptr;

    struct SegmentDeleter {
        void operator()(void *ptr) {
            if (ptr) {
                free(ptr);
            }
        }
    };

    struct HugepageSegmentDeleter {
        size_t size = 0;
        void operator()(void *ptr) const {
            if (ptr && size > 0) {
                free_buffer_mmap_memory(ptr, size);
            }
        }
    };

    struct AscendSegmentDeleter {
        std::string protocol = "ascend";
        void operator()(void *ptr) {
            if (ptr) {
                free_memory(protocol.c_str(), ptr);
            }
        }
    };

    struct UbSegmentDeleter {
        size_t size = 0;
        std::string protocol = "ub";
        void operator()(void *ptr) const {
            if (ptr && size > 0) {
                free_memory(protocol.c_str(), ptr);
            }
        }
    };

#ifdef USE_VRAM_SEGMENT
    struct VRAMSegmentDeleter {
        void operator()(void *ptr) {
            if (ptr) {
                free_memory("vram", ptr);
            }
        }
    };
#endif

#if defined(USE_SUNRISE)
    struct SunriseSegmentDeleter {
        void operator()(void *ptr) {
            if (ptr) {
                sunrise_free_memory(ptr);
            }
        }
    };
#endif

#ifdef USE_MEMFABRIC
    struct MemFabricSegmentDeleter {
        std::string protocol = "ascend";
        void operator()(void *ptr) {
            if (ptr) {
                free_memory(protocol.c_str(), ptr);
            }
        }
    };
#endif

    std::vector<std::unique_ptr<void, HugepageSegmentDeleter>>
        hugepage_segment_ptrs_;
    std::vector<std::unique_ptr<void, SegmentDeleter>> segment_ptrs_;
    std::vector<std::unique_ptr<void, AscendSegmentDeleter>>
        ascend_segment_ptrs_;
#ifdef USE_MEMFABRIC
    std::vector<std::unique_ptr<void, MemFabricSegmentDeleter>>
        memfabric_segment_ptrs_;
#endif
    std::vector<std::unique_ptr<void, UbSegmentDeleter>> ub_segment_ptrs_;
#ifdef USE_VRAM_SEGMENT
    std::vector<std::unique_ptr<void, VRAMSegmentDeleter>> vram_segment_ptrs_;
#endif
#if defined(USE_SUNRISE)
    std::vector<std::unique_ptr<void, SunriseSegmentDeleter>>
        sunrise_segment_ptrs_;
#endif
    std::vector<std::shared_ptr<RegisteredPinnedRegion>>
        setup_segment_pinned_regions_;
    bool setup_segment_memory_must_leak_ = false;
    std::string protocol;
    std::string device_name;
    std::string local_hostname;
    std::string local_rpc_addr;
    std::unique_ptr<coro_rpc::coro_rpc_server> offload_rpc_server_;
    int offload_rpc_port_ = 0;

    // SSD prefetch (best-effort SSD->DRAM promotion on exist probes). Off
    // unless enable_ssd_prefetch is set in the config; knobs are read from
    // the config dict in setup_internal. See
    // docs/source/design/store/ssd-prefetch.md.
    std::unique_ptr<SsdPrefetcher> prefetcher_;
    bool enable_ssd_prefetch_ = false;
    int64_t ssd_prefetch_cooldown_sec_ = DEFAULT_SSD_PREFETCH_COOLDOWN_SEC;
    int64_t ssd_prefetch_dedup_ttl_sec_ = DEFAULT_SSD_PREFETCH_DEDUP_TTL_SEC;
    bool use_hugepage_ = false;
    bool prefer_direct_io_host_mmap_ = false;
    // NoF runtime (initiator + DMA allocator) created during setup_internal.
    // Both components are additionally owned by client_ /
    // client_buffer_allocator_ (in the PyClient base), so member declaration
    // order is not load-bearing.
    NofRuntime nof_runtime_{};

    struct MappedShm {
        UUID owner{};
        std::string shm_name;
        // Offset = real_base - dummy_base
        uintptr_t shm_addr_offset = 0;
        void *shm_buffer = nullptr;
        size_t shm_size = 0;
        uintptr_t dummy_base_addr = 0;
        // Whether this receiver-side mapping was registered with SPDK for NoF
        // zero-copy (see RealClient::map_shm_internal_with_device). Must be
        // unregistered before munmap on every teardown path.
        bool spdk_registered = false;
        // Set when the transfer engine's unregisterLocalMemory() failed during
        // teardown: TE still holds this region (RdmaTransport does not
        // deregister the MR when the metadata update fails, and
        // TransferEngineImpl keeps its region record), so the mapping must not
        // be munmapped until a later retry releases it (see
        // RetryQuarantinedShmsLocked).
        bool te_unregister_pending = false;
        bool is_ascend = false;
        bool is_ipc = false;
        // Ascend physical device id from dummy (dummy-real RPC).
        int32_t device_id = kInvalidPhysicalDeviceId;
        uint64_t vmm_handle = 0;
        std::string ipc_key_data;
    };

    // Each DummyClient owns a separate session namespace while all transfers
    // use this RealClient's existing Client and TransferEngine.
    struct PutSessionEntry {
        std::vector<Replica::Descriptor> replicas;
        uint64_t object_size{0};
        ReplicaWriteMode write_mode{ReplicaWriteMode::SINGLE_REPLICA};
        enum class State {
            kWritable,
            kUncertainStart,
            kFinalizing,
            kRevoking,
            kMemoryFinalized,
        };
        State state{State::kWritable};
        size_t inflight_transfers{0};
        std::optional<ColdWriteRequest> cold_request;
    };
    struct SessionState {
        std::mutex mutex;
        std::condition_variable cv;
        std::unordered_map<std::string, QueryResult> get_sessions;
        std::unordered_map<std::string, PutSessionEntry> put_sessions;
        // A start, end or revoke owns its keys until its RPCs return and the
        // corresponding local session changes are applied.
        std::unordered_set<std::string> put_session_operations;
    };

    enum class CudaRegistrationState {
        kQuarantined,  // Initial registration did not confirm MR ownership.
        kRegistered,
        kUnregisterPending,
        kClosePending,  // No MR remains; only the CUDA import needs closing.
    };
    struct CudaRegisteredAllocation {
        device::CudaIpcBufferMapping mapping;
        CudaRegistrationState state = CudaRegistrationState::kQuarantined;
    };
    struct CudaRegisteredBuffer {
        CudaIpcBufferHandle handle;
        std::shared_ptr<CudaRegisteredAllocation> allocation;
    };
    struct ShmContext {
        // dummy_client_mutex_ pins the table entry. Only this client's
        // operations must drain before its mappings can be released.
        std::shared_mutex io_mutex;
        bool retired = false;
        std::map<uint64_t, CudaRegisteredBuffer> cuda_buffers;
        // Detach before unmapping. Outstanding revokes retain only the
        // namespace, never the SHMs or a new connection with the same UUID.
        std::unique_ptr<SessionState> sessions =
            std::make_unique<SessionState>();
        std::atomic<bool> sessions_closing{false};
        // List of all mapped shared memory for this client
        std::vector<MappedShm> mapped_shms;
        std::shared_ptr<ClientBufferAllocator> client_buffer_allocator =
            nullptr;
        // Buffers held by dummy via acquire_buffer; keyed by dummy address
        // Readers pin mappings with io_mutex. Handle publication and
        // release also serialize on handles_mutex.
        std::mutex handles_mutex;
        std::unordered_map<uint64_t, std::shared_ptr<BufferHandle>>
            active_handles;
    };
    mutable std::shared_mutex dummy_client_mutex_;
    std::unordered_map<UUID, ShmContext, boost::hash<UUID>> shm_contexts_;
    // Lock order is table, client I/O, then registration. Only control
    // operations touch the shared import and SHM quarantine registries.
    std::mutex dummy_registration_mutex_;
    // Clients aliasing an allocation share one MR and one IPC import.
    std::unordered_map<std::string, std::shared_ptr<CudaRegisteredAllocation>>
        cuda_allocations_;
    // Remember uncertain imports after releasing the client's other resources.
    // An unmap acknowledgement would allow the exporter to free its allocation.
    std::unordered_set<UUID, boost::hash<UUID>> clients_with_quarantined_cuda_;
    bool dummy_cuda_io_pending(const ShmContext &context) const;
    template <typename Buffers, typename Sizes, typename Result>
    Result confirm_dummy_cuda_io(bool used_cuda, const Buffers &buffers,
                                 const Sizes &sizes, Result result) const;
    bool retry_dummy_quarantine_locked(const UUID &client_id);
    tl::expected<void, ErrorCode> unregister_cuda_buffer_locked(
        ShmContext &context, uint64_t dummy_addr);
    tl::expected<void, ErrorCode> register_cuda_buffer_with_fd(
        uint64_t dummy_addr, const CudaIpcBufferHandle &handle,
        const UUID &client_id, int fd);
    tl::expected<void, ErrorCode> unregister_cuda_buffer_internal(
        uint64_t dummy_addr, const CudaIpcBufferHandle &handle,
        const UUID &client_id);

    mutable std::shared_mutex registered_buffer_mutex_;
    // Reserve each address while TE and NoF registration run without the lock.
    std::unordered_set<void *> registering_buffers_;
    struct BufferCleanup {
        enum class Stage { kTransferEngine, kNof, kComplete };
        std::mutex mutex;
        Stage stage = Stage::kTransferEngine;
    };
    struct BufferRegistrationRecord {
        size_t size;
        // A cleanup attempt hides this range from readers. Queued unregisters
        // keep the same cleanup state across retries and address reuse.
        std::shared_ptr<BufferCleanup> cleanup = nullptr;
    };
    // A present record means "registered OR cleanup-pending": a record is
    // retained when NoF/TE cleanup failed, in which case the buffer must
    // stay mapped until the cleanup retry succeeds (or process exit).
    std::unordered_map<void *, BufferRegistrationRecord>
        registered_buffer_sizes_;
    // Read-only routing index under registered_buffer_mutex_. Imports do
    // not participate in Store buffer cleanup or SPDK registration.
    std::map<uintptr_t, size_t> cuda_import_ranges_;
    std::optional<WritableBufferRegion> local_buffer_region_;

    SessionState real_sessions_;
    std::mutex session_put_owners_mutex_;
    std::unordered_map<std::string, SessionState *> session_put_owners_;
    bool claim_session_put_owner(SessionState &sessions,
                                 const std::string &key);
    void release_session_put_owner(SessionState &sessions,
                                   const std::string &key);

    class PutSessionOperation {
       public:
        PutSessionOperation(SessionState &sessions, size_t key_count);
        ~PutSessionOperation();
        PutSessionOperation(const PutSessionOperation &) = delete;
        PutSessionOperation &operator=(const PutSessionOperation &) = delete;

        // Call with sessions.mutex held.
        bool TryClaim(const std::string &key);

       private:
        SessionState &sessions_;
        // References to claimed set elements survive rehash.
        std::vector<const std::string *> keys_;
    };

    std::vector<tl::expected<void, ErrorCode>> prepare_put_session_finalize(
        SessionState &sessions, const std::vector<std::string> &keys,
        PutSessionOperation &operation);
    void revoke_put_session_disks(
        SessionState &sessions, const std::vector<std::string> &keys,
        std::vector<tl::expected<void, ErrorCode>> &results);
    void revoke_put_sessions(
        SessionState &sessions, const std::vector<std::string> &keys,
        std::vector<tl::expected<void, ErrorCode>> &results);
    std::vector<int> batch_get_session_start_impl(
        SessionState &sessions, const std::vector<std::string> &keys);
    int batch_get_session_end_impl(SessionState &sessions,
                                   const std::vector<std::string> &keys);
    std::vector<int> batch_get_into_multi_buffer_ranges_impl(
        SessionState &sessions, const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const std::vector<std::vector<size_t>> &all_src_offsets);
    std::vector<int> batch_put_session_start_impl(
        SessionState &sessions, const std::vector<std::string> &keys,
        const std::vector<size_t> &sizes, const ReplicateConfig &config);
    std::vector<int> batch_put_from_multi_buffer_ranges_impl(
        SessionState &sessions, const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const std::vector<std::vector<size_t>> &all_dst_offsets);
    std::vector<int> batch_put_session_end_impl(
        SessionState &sessions, const std::vector<std::string> &keys);
    std::vector<int> batch_put_session_revoke_impl(
        SessionState &sessions, const std::vector<std::string> &keys);
    struct ClosingSessions {
        std::unique_ptr<SessionState> sessions;
        unsigned attempts = 0;
        std::chrono::steady_clock::time_point next_attempt{};
    };
    // Unmap RPCs can outlive their table entries. Drain them before shutdown.
    RpcDrainGuard session_cleanup_drain_;
    std::mutex closing_sessions_mutex_;
    std::vector<ClosingSessions> closing_sessions_;  // closing_sessions_mutex_
    ErrorCode cleanup_detached_sessions(ClosingSessions closing);
    ErrorCode retry_closing_sessions(bool shutdown);
    tl::expected<void, ErrorCode> unmap_dummy_client(const UUID &client_id,
                                                     bool ascend, bool expire,
                                                     bool &expired);
    void erase_put_session_locked(SessionState &sessions,
                                  const std::string &key);
    ErrorCode unregister_dummy_cuda_buffers(ShmContext &context);
    ErrorCode cleanup_session_state(SessionState &sessions);
    ShmContext *pin_dummy_context(const UUID &client_id,
                                  std::shared_lock<std::shared_mutex> &io_lock);
    ShmContext *start_dummy_context(
        const UUID &client_id, std::shared_lock<std::shared_mutex> &table_lock,
        std::shared_lock<std::shared_mutex> &io_lock);

    // Dummy VA -> real VA using mapped_shms; last_hit_shm caches locality.
    bool map_dummy_range_in_shm(const MappedShm &shm, uint64_t dummy_addr,
                                size_t offset, size_t size,
                                void *&out_real) const;

    bool map_dummy_buffer_to_real(const ShmContext &shm_ctx,
                                  uint64_t dummy_addr, size_t buf_size,
                                  const MappedShm *&last_hit_shm,
                                  void *&out_real,
                                  size_t *out_capacity = nullptr,
                                  bool *used_cuda = nullptr) const;

    bool map_dummy_buffer_range_to_real(const ShmContext &shm_ctx,
                                        uint64_t dummy_addr, size_t dst_offset,
                                        size_t size, void *&out_real,
                                        bool *used_cuda = nullptr) const;

    std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>
    get_into_ranges_shm_helper_impl(
        const std::vector<uint64_t> &dummy_buffers,
        const std::vector<size_t> &dummy_buffer_sizes,
        const std::vector<size_t> *buffer_capacities,
        const std::vector<std::vector<std::string>> &all_keys,
        const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
        const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
        const std::map<std::string, CachedQueryResultResponse>
            &cached_query_results,
        int32_t device_id, const UUID &client_id);

    tl::expected<std::vector<void *>, ErrorCode> map_dummy_addrs_to_real_ptrs(
        const ShmContext &context, const std::vector<uint64_t> &dummy_addrs,
        const std::vector<size_t> &sizes, const UUID &client_id,
        std::vector<size_t> *capacities = nullptr,
        bool *used_cuda = nullptr) const;

    tl::expected<std::vector<std::vector<void *>>, ErrorCode>
    map_dummy_nested_addrs_to_real_ptrs(
        const ShmContext &context,
        const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const std::vector<std::string> &keys, const UUID &client_id,
        bool *used_cuda = nullptr) const;

    // Reject new work once teardown begins; cleanup calls serialize to
    // completion
    std::atomic<bool> closed_{false};

    // Latched when teardown's NoF buffer cleanup failed: repeat teardown
    // calls retry the cleanup and keep reporting the failure until it heals.
    std::atomic<bool> nof_buffer_cleanup_failed_{false};

    // Counts every LOCAL_DISK read served via peer offload-RPC.
    std::atomic<int64_t> offload_rpc_read_count_{0};

    // Dummy Client manage related members
    void run_dummy_client_monitor_tick();
    int start_dummy_client_monitor();
    void stop_dummy_client_monitor();
    TimerScheduler dummy_client_monitor_scheduler_{1};
    TimerScheduler::TimerPtr dummy_client_monitor_timer_;
    static constexpr uint64_t kDummyClientMonitorSleepMs =
        1000;  // 1000 ms sleep between client monitor checks
   private:
    friend class RealClientHeartbeatTestPeer;
    struct DummyClientHeartbeat {
        std::chrono::steady_clock::time_point last_seen;
        bool needs_remount = false;
        // A zero-pool client can start a session before mapping its first SHM.
        bool allow_empty_context = false;
        bool persistent = false;
    };
    // Never hold this mutex while waiting for dummy_client_mutex_ or doing
    // memory registration/teardown. Ping must make progress during those calls.
    std::mutex dummy_heartbeat_mutex_;
    std::unordered_map<UUID, DummyClientHeartbeat, boost::hash<UUID>>
        dummy_heartbeats_;
    std::weak_ptr<Client> dummy_ping_client_;
    std::unordered_map<UUID, size_t, boost::hash<UUID>>
        pending_dummy_registrations_;
    const int64_t dummy_client_live_ttl_sec_ = DEFAULT_CLIENT_LIVE_TTL_SEC;
    class DummyRegistrationGuard {
       public:
        DummyRegistrationGuard(RealClient &owner, const UUID &client_id);
        ~DummyRegistrationGuard();
        DummyRegistrationGuard(const DummyRegistrationGuard &) = delete;
        DummyRegistrationGuard &operator=(const DummyRegistrationGuard &) =
            delete;

        void mark_registered(bool is_local_buffer);

       private:
        RealClient &owner_;
        UUID client_id_;
    };
    // The table pin protects context lifetime through deregistration.
    tl::expected<void, ErrorCode> unmap_shm_locked(
        const UUID &client_id, std::shared_lock<std::shared_mutex> &table_lock,
        std::unique_ptr<SessionState> &retiring);
    // Ascend uses the exclusive table lock.
    tl::expected<void, ErrorCode> ascend_unmap_shm_locked(
        const UUID &client_id, std::unique_ptr<SessionState> &retiring);
    bool try_expire_dummy_client(const UUID &client_id);

    // Maps nested dummy SHM addresses under a shared dummy_client_mutex_ lock
    // and invokes `fn(real_buffers, has_cuda)` while keeping that lock held.
    template <typename ResultT, typename Fn>
    std::vector<tl::expected<ResultT, ErrorCode>> WithMappedDummyMultiBuffers(
        const UUID &client_id, int32_t device_id,
        const std::vector<std::string> &keys,
        const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes, Fn &&fn);

   public:
    int64_t view_version_ = 0;

    // IPC Server members for receiving FD from Dummy Clients
    std::string ipc_socket_path_;
    const UUID daemon_id_ = generate_uuid();
    std::unique_ptr<UdsAcceptor> uds_acceptor_;
    // Created by the acceptor, drained after the acceptor joins.
    class CudaIpcWorkers;
    std::unique_ptr<CudaIpcWorkers> cuda_ipc_workers_;
    int start_ipc_server();
    int stop_ipc_server();
    // Embedded HTTP server for health-check / metrics
    std::unique_ptr<coro_http::coro_http_server> http_server_;
    int start_http_server(int port);
    void stop_http_server();

    void handle_ipc_shm_register(UdsConnection &connection);
    void handle_ipc_cuda_request(UdsConnection &connection,
                                 IpcRequestType type);
    void handle_ipc_shm_fd_request(UdsConnection &connection);

    void teardown_ascend_shm_buffer(MappedShm &shm);
    tl::expected<void, ErrorCode> setup_ascend_internal(
        size_t local_buffer_size);

   private:
    tl::expected<std::string, ErrorCode> StartEmbeddedMaster(
        bool enable_ssd_offload);

    class OffloadReadThreadPool;
    OffloadReadThreadPool *GetOrCreateOffloadReadPool();
    OffloadReadThreadPool *GetOrCreateOffloadVerifyPool();
    void StopOffloadReadPool();
    void StopOffloadVerifyPool();
    tl::expected<void, ErrorCode> InitFileStorageAndOpenOffloadAdmission(
        std::chrono::milliseconds drain_log_interval = std::chrono::seconds(5));

    // Register and unregister share this lock while using the backends.
    // Teardown takes it exclusively before destroying the client.
    std::shared_mutex teardown_mutex_;
    ErrorCode storage_shutdown_error_ = ErrorCode::OK;
    RpcDrainGuard offload_rpc_drain_;
    // Separate drain guard for release_offload_buffer so failed-Init() rollback
    // can stop new read/verify requests while still letting remote readers
    // release already-granted staging buffer leases before Shutdown().
    RpcDrainGuard offload_release_drain_;
    // Protects lazy creation and teardown of offload_read_pool_ and
    // offload_verify_pool_; fast-path atomic pointers are valid while callers
    // hold a live offload_rpc_drain_ ScopedCall.
    std::mutex offload_read_pool_mutex_;
    std::unique_ptr<OffloadReadThreadPool> offload_read_pool_;
    std::atomic<OffloadReadThreadPool *> offload_read_pool_fast_{nullptr};
    std::unique_ptr<OffloadReadThreadPool> offload_verify_pool_;
    std::atomic<OffloadReadThreadPool *> offload_verify_pool_fast_{nullptr};
    friend class RealClientShutdownTestPeer;
    void InitColdWrites();
    void StopColdWrites();
    struct ColdWriteSession;
    struct ColdWriteRuntime;
    std::shared_ptr<ColdWriteRuntime> cold_write_runtime_;
    std::unique_ptr<class EmbeddedMaster> embedded_master_;

    struct SessionRangeReadRequest {
        std::string object_key;
        size_t result_index;
        Replica::Descriptor selected_replica;
        QueryResult cached_query_result;
        std::vector<void *> destination_buffers;
        std::vector<size_t> range_sizes;
        std::vector<size_t> source_offsets;
        size_t transferred_bytes;
        std::chrono::steady_clock::time_point lease_deadline;
        SessionState *session_state;
    };

    struct SessionRangeReadPlan {
        std::vector<SessionRangeReadRequest> memory_requests;
        std::vector<SessionRangeReadRequest> dfs_requests;
        std::vector<SessionRangeReadRequest> local_disk_requests;
        std::vector<SessionRangeReadRequest> disk_requests;
    };

    struct DfsSessionStagingArena {
        std::shared_ptr<BufferHandle> staging_buffer;
        std::unordered_map<std::string, size_t> object_offsets;
        std::vector<std::string> object_keys;
        std::vector<QueryResult> cached_query_results;
        std::unordered_map<std::string, std::vector<Slice>> object_slices;
        std::unordered_map<std::string, uint64_t> window_offsets;
        std::unordered_map<std::string, uint64_t> window_lengths;
    };

    bool validate_session_range_batch_arguments(
        const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const std::vector<std::vector<size_t>> &all_src_offsets) const;

    std::vector<SessionRangeReadRequest> prepare_session_range_read_requests(
        SessionState &sessions, const std::vector<std::string> &keys,
        const std::vector<std::vector<void *>> &all_buffers,
        const std::vector<std::vector<size_t>> &all_sizes,
        const std::vector<std::vector<size_t>> &all_src_offsets,
        std::vector<int> &results);

    SessionRangeReadPlan classify_session_range_read_requests(
        std::vector<SessionRangeReadRequest> requests,
        std::vector<int> &results);

    void execute_session_memory_range_reads(
        const std::vector<SessionRangeReadRequest> &requests,
        std::vector<int> &results);

    DfsSessionStagingArena build_dfs_session_staging_arena(
        const std::vector<SessionRangeReadRequest> &requests,
        std::vector<int> &results);

    bool session_range_requests_target_device(
        const std::vector<SessionRangeReadRequest> &requests) const;

    void execute_session_dfs_range_reads(
        const std::vector<SessionRangeReadRequest> &requests,
        std::vector<int> &results);

    void execute_session_local_disk_range_reads(
        const std::vector<SessionRangeReadRequest> &requests,
        std::vector<int> &results);

    void execute_session_disk_range_reads(
        const std::vector<SessionRangeReadRequest> &requests,
        std::vector<int> &results);

    tl::expected<void, ErrorCode> scatter_session_range_read(
        const SessionRangeReadRequest &request, const void *staging_buffer,
        uint64_t window_offset) const;

    void complete_staged_session_range_read(
        const SessionRangeReadRequest &request, const void *staging_buffer,
        uint64_t window_offset, std::vector<int> &results);

    bool invalidate_expired_get_session(const SessionRangeReadRequest &request,
                                        std::vector<int> &results);

    void mark_get_session_lease_expired_locked(
        const SessionRangeReadRequest &request, std::vector<int> &results);

    static void fail_file_backed_requests_for_key(
        const std::vector<SessionRangeReadRequest> &requests,
        const std::string &object_key, ErrorCode error,
        std::vector<int> &results);

    tl::expected<void, ErrorCode> setup_internal(
        const EgmStorePoolConfig &egm_config, const std::string &local_hostname,
        const std::string &metadata_server, size_t global_segment_size,
        size_t local_buffer_size, const std::string &protocol,
        const std::string &rdma_devices, const std::string &master_server_addr,
        const std::shared_ptr<TransferEngine> &transfer_engine,
        const std::string &ipc_socket_path, int local_rpc_port,
        bool enable_ssd_offload, bool start_offload_rpc_server,
        const std::string &ssd_offload_path, const std::string &tenant_id,
        bool enable_client_http_server, int client_http_port,
        bool enable_embedded_master, bool enable_ssd_prefetch,
        int64_t ssd_prefetch_cooldown_sec, int64_t ssd_prefetch_dedup_ttl_sec);

    friend class DummyClientCudaLifecycleTest;
    friend class DirectGpuReadTest;
    friend class test::PrefetchTeardownTest;
    friend class test::RealClientTeardownTest;
    friend class testing::DummyClientSessionTest;
    friend class RangedDiskLeaseTest;

    bool can_use_direct_memory_read(const Replica::Descriptor &replica,
                                    void *buffer, size_t size) const;

    // DFS replicas whose fs adapter accepts arbitrary host read buffers are
    // read straight into host destinations; device destinations, more than
    // IOV_MAX destinations and other DFS adapters keep the staging buffer.
    bool can_use_direct_dfs_read(const Replica::Descriptor &replica,
                                 const std::vector<void *> &buffers) const;

    std::unordered_map<std::string, MountedSegmentRecord>
        mounted_segment_records_;
    std::mutex mounted_segment_records_mutex_;

    std::unordered_map<std::string, AllocatedSegmentRecord>
        allocated_segment_records_;
    std::mutex allocated_segment_records_mutex_;

    // An EGM VMM allocation together with the mount bookkeeping that says
    // whether its cleanup was confirmed. Teardown needs both: a confirmed
    // rollback means the backing can still be released even though the Client
    // record is already gone, while an uncertain one must be retained.
    struct EgmSegmentRecord {
        std::unique_ptr<NvlinkHostNumaAllocation> allocation;
        std::shared_ptr<Client::MnnvlMountState> mount_state;
    };
    // Owners awaiting teardown, including mounts without a Client record.
    std::vector<EgmSegmentRecord> egm_segments_;

    void ReleaseMountedSegmentRecord(const std::string &segment_id);
    void ReleaseAllMountedSegmentRecords();
    void ReleaseAllocatedSegmentRecord(const std::string &segment_id);
    void ReleaseAllAllocatedSegmentRecords();

    // MappedShm whose spdk_mem_unregister() (spdk_registered) or transfer
    // engine unregisterLocalMemory() (te_unregister_pending) failed during
    // teardown. The mapping is deliberately retained (never munmapped) so
    // neither SPDK nor the transfer engine keeps a registration to a
    // freed/reused VA; retried on later teardown entry points. Guarded by
    // dummy_client_mutex_.
    std::vector<MappedShm> quarantine_shms_;

    // Re-attempt TE + SPDK unregister and munmap of quarantine_shms_. Caller
    // must hold dummy_client_mutex_. Failures stay quarantined; returns OK
    // only when nothing remains quarantined.
    ErrorCode RetryQuarantinedShmsLocked();
};

}  // namespace mooncake
