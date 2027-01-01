#pragma once

#include "client/p2p_client_config.h"
#include <csignal>
#include <glog/logging.h>
#include <ylt/coro_io/client_pool.hpp>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "client/p2p_pyclient.h"
#include "client/shm_helper.h"
#include <atomic>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <thread>

namespace mooncake {

class DummyClient : public PyClient {
   public:
    DummyClient();
    ~DummyClient();

    int64_t unregister_shm();

    int setup(DummyClientConfig& config);

    bool is_initialized() const override { return ping_running_.load(); }

    int init_all(const std::string& protocol, const std::string& device_name,
                 size_t mount_segment_size) override {
        // Dummy client does not support real setup
        LOG_EVERY_N(ERROR, 100)
            << "DummyClient::init_all is unsupported, rc=-1";
        return -1;
    }

    uint64_t alloc_from_mem_pool(size_t size) override;

    // if a dummy client has connected to a real client,
    // return the mode of real client
    DeploymentMode get_deployment_mode() const override {
        return deployment_mode_;
    }

    int put(const std::string& key, std::span<const char> value,
            const std::optional<WriteConfig>& config = std::nullopt) override;

    int register_buffer(void* buffer, size_t size) override;

    int unregister_buffer(void* buffer) override;

    int64_t get_into(
        const std::string& key, void* buffer, size_t size,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    std::vector<int64_t> batch_get_into(
        const std::vector<std::string>& keys, const std::vector<void*>& buffers,
        const std::vector<size_t>& sizes,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    std::vector<int> batch_get_into_multi_buffers(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        bool aggregate_same_segment_task,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    int put_from(
        const std::string& key, void* buffer, size_t size,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    int put_from_with_metadata(
        const std::string& key, void* buffer, void* metadata_buffer,
        size_t size, size_t metadata_size,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    std::vector<int> batch_put_from(
        const std::vector<std::string>& keys, const std::vector<void*>& buffers,
        const std::vector<size_t>& sizes,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    std::vector<int> batch_put_from_multi_buffers(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    std::shared_ptr<BufferHandle> get_buffer(
        const std::string& key,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    // Byte RPCs copy the payload. Prefer get_into or batch_get_into for
    // performance-sensitive reads into registered SHM.
    tl::expected<std::string, ErrorCode> get(
        const std::string& key,
        const std::optional<ReadConfig>& config = std::nullopt);

    std::vector<tl::expected<std::string, ErrorCode>> get_batch(
        const std::vector<std::string>& keys,
        const std::optional<ReadConfig>& config = std::nullopt);

    std::vector<std::shared_ptr<BufferHandle>> batch_get_buffer(
        const std::vector<std::string>& keys,
        const std::optional<ReadConfig>& config = std::nullopt) override;

    int put_parts(
        const std::string& key, std::vector<std::span<const char>> values,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    int put_batch(
        const std::vector<std::string>& keys,
        const std::vector<std::span<const char>>& values,
        const std::optional<WriteConfig>& config = std::nullopt) override;

    [[nodiscard]] std::string get_hostname() const override;

    int remove(const std::string& key, bool force = false) override;

    long remove_by_regex(const std::string& str, bool force = false) override;

    long remove_all(bool force = false) override;

    long remove_all_local() override;

    int remove_local(const std::string& key) override;

    int is_exist(const std::string& key) override;

    std::vector<int> batch_is_exist(
        const std::vector<std::string>& keys) override;

    int64_t get_size(const std::string& key) override;

    std::map<std::string, std::vector<ObjectDescriptor>> batch_get_replica_desc(
        const std::vector<std::string>& keys);
    std::vector<ObjectDescriptor> get_replica_desc(const std::string& key);

    int tear_down_all() override;

   private:
    ErrorCode connect_(const std::string& server_address);

    int register_shm_via_ipc_(const ShmHelper::ShmSegment* shm,
                              bool is_local = false);

    bool reregister_all_shms_();

    /**
     * @brief Generic RPC invocation helper for single-result operations
     * @tparam ServiceMethod Pointer to WrappedMasterService member function
     * @tparam ReturnType The expected return type of the RPC call
     * @tparam Args Parameter types for the RPC call
     * @param args Arguments to pass to the RPC call
     * @return The result of the RPC call
     */
    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] tl::expected<ReturnType, ErrorCode> invoke_rpc_(
        Args&&... args);

    /**
     * @brief Generic RPC invocation helper for batch operations
     * @tparam ServiceMethod Pointer to WrappedMasterService member function
     * @tparam ResultType The expected return type of the RPC call
     * @tparam Args Parameter types for the RPC call
     * @param input_size Size of input batch for error handling
     * @param args Arguments to pass to the RPC call
     * @return Vector of results from the batch RPC call
     */
    template <auto ServiceMethod, typename ResultType, typename... Args>
    [[nodiscard]] std::vector<tl::expected<ResultType, ErrorCode>>
    invoke_batch_rpc_(size_t input_size, Args&&... args);

    /**
     * @brief Accessor for the coro_rpc_client pool. Since coro_rpc_client
     * pool cannot reconnect to a different address, a new coro_rpc_client
     * pool is created if the address is different from the current one.
     */
    class RpcClientAccessor {
       public:
        void set_client_pool(
            std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
                client_pool) {
            std::lock_guard<std::shared_mutex> lock(client_mutex_);
            client_pool_ = client_pool;
        }

        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
        get_client_pool() {
            std::shared_lock<std::shared_mutex> lock(client_mutex_);
            return client_pool_;
        }

       private:
        mutable std::shared_mutex client_mutex_;
        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
            client_pool_;
    };
    RpcClientAccessor client_accessor_;

    // The client identification.
    const UUID client_id_;

    std::shared_ptr<coro_io::client_pools<coro_rpc::coro_rpc_client>>
        client_pools_;

    // Mutex to insure the Connect function is atomic.
    mutable Mutex connect_mutex_;
    // The address which is passed to the coro_rpc_client
    std::string client_addr_param_ GUARDED_BY(connect_mutex_);

    DeploymentMode deployment_mode_ = DeploymentMode::UNKNOWN;

    // Serialize registration and unregistration with replay so an older
    // snapshot cannot re-register a segment after its removal.
    std::mutex shm_mutex_;
    ShmHelper* shm_helper_ = nullptr;
    std::string ipc_socket_path_;

    // Shares the business pool unless a dedicated heartbeat port is set.
    std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
        heartbeat_pool_;
    std::thread ping_thread_;
    std::atomic<bool> ping_running_{false};
    void ping_thread_main_();
    std::atomic<bool> connected_{false};
};

}  // namespace mooncake
