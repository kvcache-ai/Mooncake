#pragma once

#include <atomic>
#include <csignal>
#include <async_simple/Future.h>
#include <boost/lockfree/queue.hpp>
#include <boost/functional/hash.hpp>
#include <future>
#include <glog/logging.h>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "client/p2p_client_config.h"
#include "client/p2p_pyclient.h"
#include "client/p2p_client_service.h"
#include "client/p2p_uds_transport.h"
#include "client_buffer.h"
#include "common/mutex.h"
#include "common/utils.h"

namespace mooncake {

using ClientServiceImpl = P2PClientService;
using ClientConfig = P2PClientConfig;

class RealClient;

// Global resource tracker to handle cleanup on abnormal termination
class ResourceTracker {
   public:
    // Get the singleton instance
    static ResourceTracker& get_instance();

    // Register a DistributedObjectStore instance for cleanup
    void register_instance(const std::shared_ptr<PyClient>& instance);

   private:
    ResourceTracker();
    ~ResourceTracker();

    // Prevent copying
    ResourceTracker(const ResourceTracker&) = delete;
    ResourceTracker& operator=(const ResourceTracker&) = delete;

    // Cleanup all registered resources
    void cleanup_all_resources_();

    // Signal handler function
    static void signal_handler_(int signal);

    // Exit handler function
    static void exit_handler_();

    Mutex mutex_;
    std::vector<std::weak_ptr<PyClient>> instances_ GUARDED_BY(mutex_);

    // Ensure cleanup runs at most once
    std::atomic<bool> cleaned_{false};

    // Dedicated signal handling thread
    void start_signal_thread_();
    std::once_flag signal_once_{};
    std::jthread signal_thread_{};  // joins on destruction
};

class RealClient : public PyClient {
   public:
    RealClient();
    ~RealClient();

    // Factory to create shared instances and auto-register to ResourceTracker
    static std::shared_ptr<RealClient> create();

    int setup(const ClientConfig& config);

    int wait_dummy_rpc_server();

    int init_all(const std::string& protocol, const std::string& device_name,
                 size_t mount_segment_size = 1024 * 1024 * 16) override;

    uint64_t alloc_from_mem_pool(size_t size) override {
        LOG_EVERY_N(ERROR, 100)
            << "RealClient::alloc_from_mem_pool is unsupported, bytes=" << size;
        return 0;
    }

    // Local readiness check used by the Python wrapper.
    bool is_initialized() const override {
        return state_.load(std::memory_order_acquire) == State::READY;
    }
    // Compile-time architecture, independent of setup or shutdown.
    DeploymentMode get_deployment_mode() const override;

    int put(const std::string& key, std::span<const char> value,
            const std::optional<WriteConfig>& config = std::nullopt) override;

    int register_buffer(void* buffer, size_t size) override;

    int unregister_buffer(void* buffer) override;

    /**
     * @brief Get object data directly into a pre-allocated buffer
     * @param key Key of the object to get
     * @param buffer Pointer to the pre-allocated buffer (must be registered
     * with register_buffer)
     * @param size Size of the buffer
     * @return Number of bytes read on success, negative value on error
     * @note The buffer address must be previously registered with
     * register_buffer() for zero-copy operations.
     * @note For KVCS copy-back, the actual Host write range must stay within
     * registered, writable, CPU-accessible memory. Do not unregister, free,
     * or reuse that memory until the entire call returns.
     * @note KVCS will not access the destination after the call returns, even
     * on timeout or failure.
     */
    int64_t get_into(
        const std::string& key, void* buffer, size_t size,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    /**
     * @brief Get object data directly into pre-allocated buffers for multiple
     * keys (batch version)
     * @param keys Vector of keys of the objects to get
     * @param buffers Vector of pointers to the pre-allocated buffers
     * @param sizes Vector of sizes of the buffers
     * @return Vector of 64-bit integers, where each element is the number of
     * bytes read on success, or a negative value on error
     * @note The buffer addresses must be previously registered with
     * register_buffer() for zero-copy operations. See get_into() for KVCS.
     */
    std::vector<int64_t> batch_get_into(
        const std::vector<std::string>& keys, const std::vector<void*>& buffers,
        const std::vector<size_t>& sizes,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    /**
     * @brief Get object data directly into pre-allocated buffers for multiple
     * keys
     * @param keys Vector of keys of the objects to get
     * @param all_buffers Vector of vectors of pointers to the pre-allocated
     * buffers
     * @param all_sizes Vector of vectors of sizes of the buffers
     * @return Vector of integers, where each element is the number of bytes
     * read on success, or a negative value on error
     * @note The buffer addresses must be previously registered with
     * register_buffer() for zero-copy operations. See get_into() for KVCS.
     */
    std::vector<int> batch_get_into_multi_buffers(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        bool aggregate_same_segment_task,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    /**
     * @brief Put object data directly from a pre-allocated buffer
     * @param key Key of the object to put
     * @param buffer Pointer to the buffer containing data (must be registered
     * with register_buffer)
     * @param size Size of the data to put
     * @return 0 on success, negative value on error
     * @note The buffer address must be previously registered with
     * register_buffer() for zero-copy operations
     */
    int put_from(
        const std::string& key, void* buffer, size_t size,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    /**
     * @brief Put object data directly from pre-allocated buffers for multiple
     * keys(metadata version, better not be directly used in Python)
     * @param keys Vector of keys of the objects to put
     * @param buffers Vector of pointers to the pre-allocated buffers
     * @param metadata_buffers Vector of pointers to the pre-allocated metadata
     * buffers
     * @param size Number of sizes of the buffers
     * @param metadata_size Number of sizes of the metadata buffers
     * @param config Replication configuration
     * @return Vector of integers, where each element is 0 on success, or a
     * negative value on error
     * @note The buffer addresses must be previously registered with
     * register_buffer() for zero-copy operations
     */
    int put_from_with_metadata(
        const std::string& key, void* buffer, void* metadata_buffer,
        size_t size, size_t metadata_size,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    /**
     * @brief Put object data directly from pre-allocated buffers for multiple
     * keys (batch version)
     * @param keys Vector of keys of the objects to put
     * @param buffers Vector of pointers to the pre-allocated buffers
     * @param sizes Vector of sizes of the buffers
     * @param config Replication configuration
     * @return Vector of integers, where each element is 0 on success, or a
     * negative value on error
     * @note The buffer addresses must be previously registered with
     * register_buffer() for zero-copy operations
     */

    std::vector<int> batch_put_from(
        const std::vector<std::string>& keys, const std::vector<void*>& buffers,
        const std::vector<size_t>& sizes,
        const std::optional<WriteConfig>& config = std::nullopt) override;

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
     * @note The buffer addresses must be previously registered with
     * register_buffer() for zero-copy operations
     */
    std::vector<int> batch_put_from_multi_buffers(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    int put_parts(
        const std::string& key, std::vector<std::span<const char>> values,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    // Copy each metadata prefix and payload into one registered buffer.
    std::vector<int> batch_put_with_metadata(
        const std::vector<std::string>& keys,
        const std::vector<std::span<const char>>& metadata,
        const std::vector<std::span<const char>>& values,
        const std::optional<WriteConfig>& config);

    int put_batch(
        const std::vector<std::string>& keys,
        const std::vector<std::span<const char>>& values,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    // Snapshot of the local service state, or an empty string if unavailable.
    [[nodiscard]] std::string get_service_state() const;

    [[nodiscard]] std::string get_hostname() const override;

    /**
     * @brief Get a buffer containing the data for a key
     * @param key Key to get data for
     * @return std::shared_ptr<BufferHandle> Buffer containing the data, or
     * nullptr if error
     */
    std::shared_ptr<BufferHandle> get_buffer(
        const std::string& key,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    /**
     * @brief Get buffers containing the data for multiple keys (batch version)
     * @param keys Vector of keys to get data for
     * @return Vector of std::shared_ptr<BufferHandle> buffers containing the
     * data, or nullptr for each key if error
     */
    std::vector<std::shared_ptr<BufferHandle>> batch_get_buffer(
        const std::vector<std::string>& keys,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    int remove(const std::string& key, bool force = false) override;

    long remove_by_regex(const std::string& str, bool force = false) override;

    long remove_all(bool force = false) override;

    long remove_all_local() override;

    int remove_local(const std::string& key) override;

    int tear_down_all() override;

    /**
     * @brief Check if an object exists
     * @param key Key to check
     * @return 1 if exists, 0 if not exists, -1 if error
     */
    int is_exist(const std::string& key) override;

    /**
     * @brief Check if multiple objects exist
     * @param keys Vector of keys to check
     * @return Vector of existence results: 1 if exists, 0 if not exists, -1 if
     * error
     */
    std::vector<int> batch_is_exist(const std::vector<std::string>& keys);

    /**
     * @brief Get the size of an object
     * @param key Key of the object
     * @return Size of the object in bytes, or -1 if error or object doesn't
     * exist
     */
    int64_t get_size(const std::string& key) override;

    // Dummy client helper functions that return tl::expected
    tl::expected<std::string, ErrorCode> get_dummy_helper(
        const std::string& key, const std::optional<ReadConfig>& config,
        const UUID& client_id);

    std::vector<tl::expected<std::string, ErrorCode>> get_batch_dummy_helper(
        const std::vector<std::string>& keys,
        const std::optional<ReadConfig>& config, const UUID& client_id);

    tl::expected<void, ErrorCode> put_dummy_helper(
        const std::string& key, std::span<const char> value,
        const std::optional<WriteConfig>& config, const UUID& client_id);

    tl::expected<void, ErrorCode> put_batch_dummy_helper(
        const std::vector<std::string>& keys,
        const std::vector<std::span<const char>>& values,
        const std::optional<WriteConfig>& config, const UUID& client_id);

    tl::expected<void, ErrorCode> put_parts_dummy_helper(
        const std::string& key, std::vector<std::span<const char>> values,
        const std::optional<WriteConfig>& config, const UUID& client_id);

    std::vector<tl::expected<int64_t, ErrorCode>> batch_get_into_dummy_helper(
        const std::vector<std::string>& keys,
        const std::vector<uint64_t>& buffers, const std::vector<size_t>& sizes,
        const std::optional<ReadConfig>& config, const UUID& client_id);

    std::vector<tl::expected<void, ErrorCode>> batch_put_from_dummy_helper(
        const std::vector<std::string>& keys,
        const std::vector<uint64_t>& dummy_buffers,
        const std::vector<size_t>& sizes,
        const std::optional<WriteConfig>& config, const UUID& client_id);

    tl::expected<void, ErrorCode> unmap_shm_internal(const UUID& client_id);

    tl::expected<void, ErrorCode> unregister_shm_buffer_internal(
        uint64_t dummy_base_addr, const UUID& client_id);

    // Dummy connection handshake: readiness and deployment architecture.
    tl::expected<DeploymentMode, ErrorCode> service_ready_internal();

    // Standalone deployment enables both Dummy RPC and heartbeat monitoring.
    tl::expected<void, ErrorCode> setup_internal(
        const ClientConfig& config, bool enable_dummy_service = false,
        size_t rpc_thread_count = 1, uint16_t rpc_port = 50052,
        uint16_t dummy_heartbeat_rpc_port = 0);

    tl::expected<void, ErrorCode> remove_internal(const std::string& key,
                                                  bool force = false);

    tl::expected<long, ErrorCode> remove_by_regex_internal(
        const std::string& str, bool force = false);

    tl::expected<int64_t, ErrorCode> remove_all_internal(bool force = false);

    tl::expected<int64_t, ErrorCode> remove_all_local_internal();

    tl::expected<void, ErrorCode> remove_local_internal(const std::string& key);

    tl::expected<bool, ErrorCode> is_exist_internal(const std::string& key);

    std::vector<tl::expected<bool, ErrorCode>> batch_is_exist_internal(
        const std::vector<std::string>& keys);

    tl::expected<int64_t, ErrorCode> get_size_internal(const std::string& key);

    std::map<std::string, std::vector<ObjectDescriptor>> batch_get_replica_desc(
        const std::vector<std::string>& keys);
    std::vector<ObjectDescriptor> get_replica_desc(const std::string& key);

    tl::expected<DummyHeartbeatResponse, ErrorCode> ping(const UUID& client_id);

   private:
    friend struct RealClientTestHelper;
    friend struct RealClientColdPeerTestAccess;

    struct MappedShm {
        std::string shm_name;
        // Offset = real_base - dummy_base
        uintptr_t shm_addr_offset = 0;
        void* shm_buffer = nullptr;
        size_t shm_size = 0;        // Actual mapping length for munmap.
        size_t requested_size = 0;  // Accessible bytes from dummy_base_addr_.
        uintptr_t dummy_base_addr = 0;
        bool te_registered = true;  // Cleared before the first munmap attempt.

        void* translate(uint64_t address, size_t size) const;
        ErrorCode release(ClientServiceImpl& service);
    };

    enum class ShmState { ACTIVE, UNREGISTERING, UNMAPPING };

    struct ShmContext {
        // Guarded by dummy_client_mutex_. Only group unmap hides the context.
        ShmState state = ShmState::ACTIVE;

        mutable SharedMutex mutex;
        std::vector<MappedShm> mapped_shms GUARDED_BY(mutex);
        std::shared_ptr<ClientBufferAllocator> client_buffer_allocator
            GUARDED_BY(mutex) = nullptr;
    };

    ClientServiceImpl::ColdDestination resolve_direct_cold_destination_(
        ClientServiceImpl& service, std::span<const Slice> capacities);
    std::vector<tl::expected<int64_t, ErrorCode>> batch_get_direct_(
        ClientServiceImpl& service, const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        const std::optional<ReadConfig>& config);

    // boost lockfree queue requires trivial assignment operator
    struct PodUUID {
        uint64_t first;
        uint64_t second;
    };

    // Internal implementations returning native results.
    // Share mem management for dummy client
    // Modified: map_shm_internal now takes fd instead of just name
    tl::expected<void, ErrorCode> map_shm_internal_(int fd,
                                                    uint64_t shm_base_addr,
                                                    size_t requested_size,
                                                    bool is_local_buffer,
                                                    const UUID& client_id);

    static tl::expected<std::vector<void*>, ErrorCode> translate_dummy_buffers_(
        const std::vector<MappedShm>& mappings,
        const std::vector<uint64_t>& addresses,
        const std::vector<size_t>& sizes, const UUID& client_id);

    tl::expected<void, ErrorCode> init_all_internal_(
        const std::string& protocol, const std::string& device_name,
        size_t mount_segment_size = 1024 * 1024 * 16);

    tl::expected<void, ErrorCode> unregister_buffer_internal_(void* buffer);

    tl::expected<void, ErrorCode> put_internal_(
        const std::string& key, std::span<const char> value,
        const std::optional<WriteConfig>& config,
        std::shared_ptr<ClientBufferAllocator> client_buffer_allocator =
            nullptr);

    tl::expected<void, ErrorCode> register_buffer_internal_(void* buffer,
                                                            size_t size);

    tl::expected<int64_t, ErrorCode> get_into_internal_(
        const std::string& key, void* buffer, size_t size,
        const std::optional<ReadConfig>& config = std::nullopt);

    std::vector<tl::expected<int64_t, ErrorCode>> batch_get_into_internal_(
        const std::vector<std::string>& keys, const std::vector<void*>& buffers,
        const std::vector<size_t>& sizes,
        const std::optional<ReadConfig>& config = std::nullopt,
        bool translated_shm = false);

    std::vector<tl::expected<int64_t, ErrorCode>>
    batch_get_into_multi_buffers_internal_(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        bool aggregate_same_segment_task,
        const std::optional<ReadConfig>& config = std::nullopt);

    tl::expected<void, ErrorCode> put_from_internal_(
        const std::string& key, void* buffer, size_t size,
        const std::optional<WriteConfig>& config = std::nullopt);

    std::vector<tl::expected<void, ErrorCode>> batch_put_from_internal_(
        const std::vector<std::string>& keys, const std::vector<void*>& buffers,
        const std::vector<size_t>& sizes,
        const std::optional<WriteConfig>& config = std::nullopt);

    std::vector<tl::expected<void, ErrorCode>>
    batch_put_from_multi_buffers_internal_(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        const std::optional<WriteConfig>& config = std::nullopt);

    tl::expected<void, ErrorCode> put_parts_internal_(
        const std::string& key, std::vector<std::span<const char>> values,
        const std::optional<WriteConfig>& config,
        std::shared_ptr<ClientBufferAllocator> client_buffer_allocator =
            nullptr);

    tl::expected<void, ErrorCode> put_batch_internal_(
        const std::vector<std::string>& keys,
        const std::vector<std::span<const char>>& values,
        const std::optional<WriteConfig>& config,
        std::shared_ptr<ClientBufferAllocator> client_buffer_allocator =
            nullptr);

    tl::expected<void, ErrorCode> destroy_();
    tl::expected<void, ErrorCode> destroy_locked_(
        std::shared_ptr<ClientServiceImpl> service = nullptr);

    std::shared_ptr<BufferHandle> get_buffer_internal_(
        const std::string& key,
        std::shared_ptr<ClientBufferAllocator> client_buffer_allocator =
            nullptr,
        const std::optional<ReadConfig>& config = std::nullopt);

    std::vector<std::shared_ptr<BufferHandle>> batch_get_buffer_internal_(
        const std::vector<std::string>& keys,
        const std::optional<ReadConfig>& config = std::nullopt);

    std::shared_ptr<ShmContext> find_shm_context_(const UUID& client_id);

    tl::expected<void, ErrorCode> cleanup_shm_(const UUID& client_id,
                                               std::optional<uint64_t> base);
    ErrorCode release_shm_context_(ClientServiceImpl& service,
                                   ShmContext& context,
                                   std::optional<uint64_t> base);
    ErrorCode release_shms_(ClientServiceImpl& service,
                            std::list<MappedShm>& mappings);
    ErrorCode retry_quarantined_shms_(ClientServiceImpl& service);

    void dummy_client_monitor_func_();
    ErrorCode start_dummy_client_monitor_();
    ErrorCode stop_dummy_client_monitor_();

    ErrorCode start_ipc_server_();
    ErrorCode stop_ipc_server_();

    ErrorCode start_dummy_rpc_server_(size_t thread_count, uint16_t port,
                                      uint16_t heartbeat_port);

    // Keep the service alive for the call. Service methods own admission.
    tl::expected<std::shared_ptr<ClientServiceImpl>, ErrorCode> get_service_()
        const;

    static tl::expected<std::shared_ptr<ClientServiceImpl>, ErrorCode>
    create_service_(const ClientConfig& config);

    void register_dummy_rpc_handlers_();

   private:
    std::string protocol_;

    // Serialize competing registrations without blocking readers during mmap.
    Mutex shm_registration_mutex_;
    mutable SharedMutex dummy_client_mutex_;
    std::unordered_map<UUID, std::shared_ptr<ShmContext>, boost::hash<UUID>>
        shm_contexts_ GUARDED_BY(dummy_client_mutex_);

    // Detached mappings belong to this RealClient, independent of any
    // active Dummy context. Never hold this lock during TE or munmap.
    Mutex quarantine_mutex_;
    std::list<MappedShm> quarantine_shms_ GUARDED_BY(quarantine_mutex_);

    // Dummy Client manage related members
    std::thread dummy_client_monitor_thread_;
    std::atomic<bool> dummy_client_monitor_running_{false};
    static constexpr uint64_t DUMMY_CLIENT_MONITOR_SLEEP_MS =
        1000;  // 1000 ms sleep between client monitor checks
    static constexpr size_t DUMMY_CLIENT_PING_QUEUE_SIZE =
        128 * 1024;  // Size of the client ping queue
    boost::lockfree::queue<PodUUID> dummy_client_ping_queue_{
        DUMMY_CLIENT_PING_QUEUE_SIZE};
    const int64_t dummy_client_live_ttl_sec_ =
        DEFAULT_DUMMY_CLIENT_LIVE_TTL_SEC;

    // IPC Server members for receiving FD from Dummy Clients
    std::string ipc_socket_path_;
    p2p_uds::Acceptor ipc_acceptor_;

    // Use the shared_ptr atomic free functions for all access (GCC 11).
    std::shared_ptr<ClientServiceImpl> client_service_;

    // Serializes setup/teardown, including resource initialization and cleanup.
    // Only setup/teardown holds this mutex.
    std::mutex lifecycle_mutex_;
    // The RPC waiter and the closing thread observe the same final result.
    bool shm_shutdown_failed_ = false;  // Protected by lifecycle_mutex_.
    enum class State { UNINITIALIZED, READY, CLOSING, CLOSED };
    // Publishes lifecycle state for status queries and deployment management
    // without taking the lifecycle mutex.
    std::atomic<State> state_{State::UNINITIALIZED};
    std::unique_ptr<coro_rpc::coro_rpc_server> dummy_rpc_server_;
    std::unique_ptr<coro_rpc::coro_rpc_server> dummy_heartbeat_server_;
    async_simple::Future<coro_rpc::err_code> dummy_rpc_exit_{nullptr};
};

}  // namespace mooncake
